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
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	chiv1 "github.com/altinity/clickhouse-operator/pkg/apis/clickhouse.altinity.com/v1"
	chconfig "github.com/altinity/clickhouse-operator/pkg/model/chi/config"
	corev1 "k8s.io/api/core/v1"

	backupv1 "github.com/openeverest/openeverest/api/v2/backup/v1"
	"github.com/openeverest/openeverest/provider-runtime/v2/controller"

	clickhousebackup "github.com/openeverest/provider-altinity-clickhouse/definition/backupclasses/clickhouse-backup"
	"github.com/openeverest/provider-altinity-clickhouse/internal/common"
)

const (
	// clickHouseQueryTimeout bounds the query, which runs in the reconcile loop.
	clickHouseQueryTimeout = 20 * time.Second
	// maxListedTables is how many tables a Backup's message names.
	maxListedTables = 5
)

// unreplicatedTablesQuery lists the tables that keep rows on a replica's own
// volume without replicating them, on any replica of any shard: ClickHouse
// reports data_paths for the engines that store data locally. Distributed
// tables only queue rows there for the tables they write to.
//
// Empty tables have nothing to lose. Rows of a replica that is down cannot be
// counted, so then every such table is listed.
const unreplicatedTablesQuery = `
WITH (SELECT count() FROM clusterAllReplicas('%[1]s', system.one)) AS replicas_up
SELECT DISTINCT concat(database, '.', name) AS t
FROM clusterAllReplicas('%[1]s', system.tables)
WHERE database NOT IN ('system', 'INFORMATION_SCHEMA', 'information_schema')
  AND NOT is_temporary
  AND notEmpty(data_paths)
  AND engine NOT LIKE 'Replicated%%'
  AND engine NOT LIKE 'Shared%%'
  AND engine != 'Distributed'
  AND (ifNull(total_rows, 1) > 0 OR replicas_up < %[2]d)
ORDER BY t
SETTINGS skip_unavailable_shards = 1
FORMAT TSVRaw`

// checkBackupComplete reports why a backup of the running cluster would leave
// data out, or "" when it would not. The operator backs up one replica of each
// shard, so rows that a table does not replicate are lost when they are on
// another one, and the backup would still succeed.
func (p *Provider) checkBackupComplete(c *controller.Context, backup *backupv1.Backup) (string, error) {
	if layout(c).replicas < 2 {
		return "", nil
	}
	var params clickhousebackup.ClickHouseBackupParameters
	if raw := backup.Spec.Parameters; raw != nil && len(raw.Raw) > 0 {
		if err := json.Unmarshal(raw.Raw, &params); err != nil {
			return "", fmt.Errorf("decode spec.parameters: %w", err)
		}
	}
	if params.AllowNonReplicatedTables {
		return "", nil
	}
	listed, err := p.nonReplicatedTables(c, clickHouseQueryTimeout)
	if err != nil || listed == "" {
		return "", err
	}
	return incompleteBackupMessage(listed, "spec.parameters.allowNonReplicatedTables"), nil
}

func incompleteBackupMessage(tables, parameter string) string {
	return fmt.Sprintf("these tables are not replicated, and a backup reads one replica of each shard, so it could "+
		"miss their rows: %s. Convert them to a Replicated engine, or set %s "+
		"to back up only the rows on that replica", tables, parameter)
}

// nonReplicatedTables names the tables of the running cluster that a backup
// would leave rows of out, "" when there are none.
func (p *Provider) nonReplicatedTables(c *controller.Context, timeout time.Duration) (string, error) {
	if layout(c).replicas < 2 {
		return "", nil
	}
	// Until an upgraded cluster is approved to leave it to the sidecars,
	// nobody can log in as the administrative user, the provider included.
	// Its backups go on unchecked, as they did before the upgrade.
	generated := &corev1.Secret{}
	if _, err := getOptional(c, generated, backupOperatorCredentialsSecretName(c.Name())); err != nil {
		return "", err
	}
	if string(generated.Data[chconfig.ClickHouseBackupSecretKeyClickHouseUsername]) != common.BackupUser {
		return "", nil
	}
	list := p.unreplicatedTables
	if list == nil {
		list = func(c *controller.Context) ([]string, error) { return unreplicatedTables(c, timeout) }
	}
	tables, err := list(c)
	if err != nil {
		return "", err
	}
	if len(tables) == 0 {
		return "", nil
	}
	listed := strings.Join(tables[:min(len(tables), maxListedTables)], ", ")
	if rest := len(tables) - maxListedTables; rest > 0 {
		listed += fmt.Sprintf(" and %d more", rest)
	}
	return listed, nil
}

// unreplicatedTables runs unreplicatedTablesQuery on the Instance's cluster.
func unreplicatedTables(c *controller.Context, timeout time.Duration) ([]string, error) {
	return queryCluster(c, timeout, fmt.Sprintf(unreplicatedTablesQuery, common.CHIClusterName, layout(c).hosts()))
}

// queryCluster runs query as the administrative user on one of the replicas of
// the Instance's cluster and returns the lines of its result.
func queryCluster(c *controller.Context, timeout time.Duration, query string) ([]string, error) {
	chi := &chiv1.ClickHouseInstallation{}
	if err := c.Get(chi, c.Name()); err != nil {
		return nil, fmt.Errorf("get ClickHouseInstallation: %w", err)
	}
	// The ports of the running cluster: a change of the TLS mode may be held.
	base := url.URL{Scheme: "http"}
	port := common.HTTPPort
	client := &http.Client{Timeout: timeout}
	if appliedTLSRequired(chi) {
		base.Scheme, port = "https", common.HTTPSPort
		roots := x509.NewCertPool()
		if !roots.AppendCertsFromPEM([]byte(readCACert(c))) {
			return nil, fmt.Errorf("no CA certificate to verify ClickHouse with in Secret %q", tlsSecretName(c))
		}
		client.Transport = &http.Transport{TLSClientConfig: &tls.Config{MinVersion: tls.VersionTLS12, RootCAs: roots}}
	}
	host := fmt.Sprintf("%s.%s.svc", clientServiceName(c.Name()), c.Namespace())
	base.Host = net.JoinHostPort(host, strconv.Itoa(port))
	username, password := readCredentials(c)
	return queryClickHouse(c, client, base.String(), username, password, query)
}

// queryClickHouse runs query over the HTTP interface at endpoint and returns
// the lines of its result.
func queryClickHouse(c *controller.Context, client *http.Client, endpoint, username, password, query string) ([]string, error) {
	defer client.CloseIdleConnections()
	req, err := http.NewRequestWithContext(c.Context(), http.MethodPost, endpoint, strings.NewReader(query))
	if err != nil {
		return nil, err
	}
	req.Header.Set("X-ClickHouse-User", username)
	req.Header.Set("X-ClickHouse-Key", password)
	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close() //nolint:errcheck
	body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return nil, fmt.Errorf("read the ClickHouse response: %w", err)
	}
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("ClickHouse answered %s: %.300s", resp.Status, strings.TrimSpace(string(body)))
	}
	return strings.FieldsFunc(string(body), func(r rune) bool { return r == '\n' }), nil
}
