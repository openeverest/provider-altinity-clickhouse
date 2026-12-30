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

// Package clickhousebackup contains the schema-bearing types for the
// "clickhouse-backup" BackupClass.
//
// +k8s:openapi-gen=true
package clickhousebackup

// ClickHouseBackupParameters describes per-Backup options. Backups cover the
// full cluster.
type ClickHouseBackupParameters struct {
	// AllowNonReplicatedTables backs up a cluster with several replicas per
	// shard even though some tables are not replicated. A backup reads one
	// replica of each shard, so rows of such a table that are only on another
	// replica are not in it. Set it when every replica has the same rows, or
	// when they can be lost. Otherwise such a backup fails before it starts, and
	// a schedule is suspended until the tables are converted.
	// +optional
	AllowNonReplicatedTables bool `json:"allowNonReplicatedTables,omitempty"`
}

// ClickHouseRestoreParameters describes per-Restore options. The provider
// restores the complete selected backup.
type ClickHouseRestoreParameters struct{}
