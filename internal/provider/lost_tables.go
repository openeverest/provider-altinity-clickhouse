// Copyright (C) 2026 The OpenEverest Contributors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package provider

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/workqueue"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	oecorev1 "github.com/openeverest/openeverest/api/v2/core/v1"
	"github.com/openeverest/openeverest/provider-runtime/v2/controller"

	"github.com/openeverest/provider-altinity-clickhouse/internal/common"
)

// reasonReplicaLostTables: a replica runs on a volume that is newer than
// replicated tables it lacks, as after losing the one before. It still gets
// queries.
const reasonReplicaLostTables = "ReplicaLostTables"

const (
	// lostTablesGrace is how long tables must be missing to be reported: a
	// restore drops and creates them.
	lostTablesGrace = time.Minute
	// lostTablesInterval is how often a cluster is asked at most, and how often
	// it is asked again while tables are missing. Nothing in Kubernetes changes
	// when they are created again.
	lostTablesInterval = 30 * time.Second
	// lostTablesTimeout bounds the query, which runs in the reconcile loop.
	lostTablesTimeout = 5 * time.Second
)

// lostTablesQuery counts the replicated tables that every replica lacks and
// another one of its shard has, by the time they were created, which Keeper
// knows. Tables are compared by their path in Keeper, so a rename on one replica
// does not count.
//
// The row without a name counts the replicas that answered.
const lostTablesQuery = `
SELECT * FROM (
SELECT '' AS replica, 0 AS created, count() AS tables FROM clusterAllReplicas('%[1]s', system.one)
UNION ALL
SELECT hosts.replica AS replica, toUnixTimestamp(keeper.ctime) AS created, uniqExact(peers.path) AS tables
FROM (
  SELECT hostName() AS host, anyIf(substitution, macro = 'shard') AS shard, anyIf(substitution, macro = 'replica') AS replica
  FROM clusterAllReplicas('%[1]s', system.macros) GROUP BY host
) AS hosts
INNER JOIN (
  SELECT DISTINCT m.shard AS shard, r.path AS path
  FROM (SELECT hostName() AS host, zookeeper_path AS path FROM clusterAllReplicas('%[1]s', system.replicas)) AS r
  INNER JOIN (SELECT hostName() AS host, substitution AS shard FROM clusterAllReplicas('%[1]s', system.macros) WHERE macro = 'shard') AS m ON r.host = m.host
) AS peers ON hosts.shard = peers.shard
INNER JOIN (
  SELECT path, ctime FROM system.zookeeper
  WHERE path IN (SELECT DISTINCT zookeeper_path FROM clusterAllReplicas('%[1]s', system.replicas)) AND name = 'replicas'
) AS keeper ON keeper.path = peers.path
WHERE (hosts.host, peers.path) NOT IN (SELECT hostName(), zookeeper_path FROM clusterAllReplicas('%[1]s', system.replicas))
GROUP BY replica, created
)
ORDER BY replica, created
SETTINGS skip_unavailable_shards = 1
FORMAT TSVRaw`

// lostTables remembers what the last query of each cluster found.
type lostTables struct {
	mu sync.Mutex
	// seen has an entry for every cluster asked.
	seen map[types.NamespacedName]lostTablesSeen
	// again asks for another reconcile, nil until the watches have started.
	again func(reconcile.Request, time.Duration)
	// query replaces the query of the running cluster in tests.
	query func(*controller.Context) ([]string, error)
}

type lostTablesSeen struct {
	asked time.Time
	// answered is how many replicas answered.
	answered int
	// since is when each replica was first seen without tables, and tables how
	// many it misses.
	since  map[string]time.Time
	tables map[string]int
}

// report adds the replicas that lost their tables to status.
func (l *lostTables) report(c *controller.Context, status controller.Status) controller.Status {
	key := types.NamespacedName{Namespace: c.Namespace(), Name: c.Name()}
	if layout(c).replicas < 2 || !status.Converged || status.Available != controller.Available {
		return status
	}
	l.mu.Lock()
	seen, again := l.seen[key], l.again
	l.mu.Unlock()

	now := time.Now()
	asked := now.Sub(seen.asked) >= lostTablesInterval
	if asked {
		seen = l.ask(c, seen, now)
		l.mu.Lock()
		if l.seen == nil {
			l.seen = map[types.NamespacedName]lostTablesSeen{}
		}
		l.seen[key] = seen
		l.mu.Unlock()
	}
	// A replica that has just started may not answer its peers yet, and
	// nothing else asks for a reconcile once it does.
	if again != nil && (!asked || len(seen.since) > 0 || seen.answered < layout(c).hosts()) {
		again(reconcile.Request{NamespacedName: key}, lostTablesInterval)
	}

	// After a restart of the provider, the Instance says what it had found.
	healthy := meta.FindStatusCondition(c.Instance().Status.Conditions, oecorev1.ConditionEngineHealthy)
	reported := healthy != nil && healthy.Reason == reasonReplicaLostTables
	var lost []string
	for _, replica := range slices.Sorted(maps.Keys(seen.since)) {
		if reported || now.Sub(seen.since[replica]) >= lostTablesGrace {
			lost = append(lost, fmt.Sprintf("%s (%d)", replica, seen.tables[replica]))
		}
	}
	if len(lost) == 0 {
		return status
	}
	return status.WithProblem(reasonReplicaLostTables, fmt.Sprintf(
		"Replicated tables are missing on ClickHouse replicas, as after losing a volume: %s. "+
			"Queries sent there fail until the tables are created again.", strings.Join(lost, ", ")))
}

// ask runs the query. When it fails, what was seen before stands.
func (l *lostTables) ask(c *controller.Context, seen lostTablesSeen, now time.Time) lostTablesSeen {
	seen.asked = now
	query := l.query
	if query == nil {
		query = func(c *controller.Context) ([]string, error) {
			return queryCluster(c, lostTablesTimeout, fmt.Sprintf(lostTablesQuery, common.CHIClusterName))
		}
	}
	lines, err := query(c)
	if err != nil {
		seen.answered = 0
		log.FromContext(c.Context()).Info("Could not check the replicas for lost tables", "error", err.Error())
		return seen
	}
	volumes, err := volumeTimes(c)
	if err != nil {
		seen.answered = 0
		log.FromContext(c.Context()).Error(err, "Could not check the replicas for lost tables")
		return seen
	}
	since, tables := map[string]time.Time{}, map[string]int{}
	for _, line := range lines {
		fields := strings.Split(line, "\t")
		if len(fields) != 3 {
			continue
		}
		replica := fields[0]
		created, _ := strconv.ParseInt(fields[1], 10, 64)
		count, _ := strconv.Atoi(fields[2])
		if replica == "" {
			seen.answered = count
			continue
		}
		// A table created since on another replica only was never lost here.
		if volume, ok := volumes[replica]; !ok || !volume.After(time.Unix(created, 0)) {
			continue
		}
		since[replica] = now
		tables[replica] += count
		if first, ok := seen.since[replica]; ok {
			since[replica] = first
		}
	}
	seen.since, seen.tables = since, tables
	return seen
}

// volumeTimes returns when the data volume of every replica was created, by the
// name ClickHouse has for the replica.
func volumeTimes(c *controller.Context) (map[string]time.Time, error) {
	pvcs := &corev1.PersistentVolumeClaimList{}
	if err := c.List(pvcs, client.MatchingLabels{common.LabelCHIName: c.Name()}); err != nil {
		return nil, fmt.Errorf("list PVCs: %w", err)
	}
	times := map[string]time.Time{}
	for i := range pvcs.Items {
		if name, ok := strings.CutPrefix(pvcs.Items[i].Name, common.DataVolumeClaimTemplateName+"-"); ok {
			times[strings.TrimSuffix(name, "-0")] = pvcs.Items[i].CreationTimestamp.Time
		}
	}
	return times, nil
}

// forget drops what is remembered of a deleted Instance.
func (l *lostTables) forget(c *controller.Context) {
	l.mu.Lock()
	defer l.mu.Unlock()
	delete(l.seen, types.NamespacedName{Namespace: c.Namespace(), Name: c.Name()})
}

// later asks for another reconcile of the Instance after d.
func (l *lostTables) later(c *controller.Context, d time.Duration) {
	if l == nil {
		return
	}
	l.mu.Lock()
	again := l.again
	l.mu.Unlock()
	if again != nil {
		again(reconcile.Request{NamespacedName: types.NamespacedName{Namespace: c.Namespace(), Name: c.Name()}}, d)
	}
}

// requeueWith wraps the handler of a watch to take hold of the queue, the only
// way for a provider to ask for a reconcile at a later time.
func (l *lostTables) requeueWith(h handler.EventHandler) handler.EventHandler {
	return handler.Funcs{
		CreateFunc: func(ctx context.Context, e event.CreateEvent, q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
			l.mu.Lock()
			l.again = q.AddAfter
			l.mu.Unlock()
			h.Create(ctx, e, q)
		},
	}
}
