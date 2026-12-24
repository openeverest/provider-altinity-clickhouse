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
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	corev1alpha1 "github.com/openeverest/openeverest/v2/api/core/v1alpha1"
	"github.com/openeverest/openeverest/v2/provider-runtime/controller"

	"github.com/openeverest/provider-altinity-clickhouse/internal/common"
)

func TestReportLostTables(t *testing.T) {
	running := controller.Status{Converged: true, Available: controller.Available}
	// The volume of replica 1 was created at 1000.
	all := "\t0\t2"
	lost := []string{all, "chi-db-clickhouse-0-1\t900\t1", "chi-db-clickhouse-0-1\t950\t2", "chi-db-clickhouse-0-1\t1100\t1"}

	type step struct {
		after  time.Duration
		status controller.Status
		lines  []string
		err    error
		// asks is whether the cluster is queried, again whether another
		// reconcile is asked for.
		asks, again bool
		want        string
	}
	for _, tc := range []struct {
		name     string
		instance *corev1alpha1.Instance
		reported bool
		steps    []step
	}{
		{name: "nothing is missing", steps: []step{{status: running, lines: []string{all}, asks: true}}},
		{name: "tables are missing, then created again", steps: []step{
			{status: running, lines: lost, asks: true, again: true},
			{after: 30 * time.Second, status: running, lines: lost, asks: true, again: true},
			{after: 30 * time.Second, status: running, lines: lost, asks: true, again: true, want: "chi-db-clickhouse-0-1 (3)"},
			{after: 30 * time.Second, status: running, lines: []string{all}, asks: true},
		}},
		{name: "a restore creates them again in time", steps: []step{
			{status: running, lines: lost, asks: true, again: true},
			{after: 30 * time.Second, status: running, lines: []string{all}, asks: true},
			{after: 40 * time.Second, status: running, lines: lost, asks: true, again: true},
		}},
		{name: "asked again soon after", steps: []step{
			{status: running, lines: []string{all}, asks: true},
			{after: time.Second, status: running, lines: lost, again: true},
			{after: 30 * time.Second, status: running, lines: lost, asks: true, again: true},
		}},
		{name: "a replica does not answer yet", steps: []step{{status: running, lines: []string{"\t0\t1"}, asks: true, again: true}}},
		{name: "a table was created on one replica only", steps: []step{
			{status: running, lines: []string{all, "chi-db-clickhouse-0-1\t1100\t1"}, asks: true},
		}},
		{name: "a failed query keeps what was found", steps: []step{
			{status: running, lines: lost, asks: true, again: true},
			{after: time.Minute, status: running, err: errors.New("connection refused"), asks: true, again: true, want: "chi-db-clickhouse-0-1 (3)"},
		}},
		{name: "reported before the provider restarted", reported: true, steps: []step{
			{status: running, lines: lost, asks: true, again: true, want: "chi-db-clickhouse-0-1 (3)"},
		}},
		{name: "a change rolls out", steps: []step{{status: controller.Status{Available: controller.Available}}}},
		{name: "clients cannot connect", steps: []step{{status: controller.Status{Converged: true, Available: controller.Unavailable}}}},
		{name: "a single replica", instance: newTestInstance("db", "ns", ""), steps: []step{{status: running}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				instance := tc.instance
				if instance == nil {
					instance = newReplicatedTestInstance("")
				}
				if tc.reported {
					instance.Status.Conditions = []metav1.Condition{{
						Type: corev1alpha1.ConditionEngineHealthy, Status: metav1.ConditionFalse, Reason: reasonReplicaLostTables,
					}}
				}
				c := newTestContext(t, instance, &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{
					Name: "data-chi-db-clickhouse-0-1-0", Namespace: "ns", CreationTimestamp: metav1.Unix(1000, 0),
					Labels: map[string]string{common.LabelCHIName: "db"},
				}})
				var asked, again bool
				var current step
				l := &lostTables{
					query: func(*controller.Context) ([]string, error) {
						asked = true
						return current.lines, current.err
					},
					again: func(r reconcile.Request, _ time.Duration) {
						again = true
						assert.Equal(t, "ns/db", r.String())
					},
				}
				for i, s := range tc.steps {
					time.Sleep(s.after)
					asked, again, current = false, false, s
					status := l.report(c, s.status)
					assert.Equal(t, s.asks, asked, "step %d: asked", i)
					assert.Equal(t, s.again, again, "step %d: reconcile again", i)
					if s.want == "" {
						assert.Empty(t, status.Problems, "step %d", i)
						continue
					}
					if assert.Len(t, status.Problems, 1, "step %d", i) {
						assert.Equal(t, reasonReplicaLostTables, status.Problems[0].Reason)
						assert.Contains(t, status.Problems[0].Message, s.want)
					}
				}
			})
		})
	}
}
