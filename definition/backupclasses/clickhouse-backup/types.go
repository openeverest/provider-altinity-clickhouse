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

// ClickHouseBackupParameters describes per-Backup options. Full-cluster
// backups currently expose no additional knobs.
type ClickHouseBackupParameters struct{}

// ClickHouseRestoreParameters describes per-Restore options. A restore always
// replaces existing schema and data from the selected full backup.
type ClickHouseRestoreParameters struct{}

// ClickHousePITRParameters is retained for schema generation compatibility.
// The class does not advertise PITR.
type ClickHousePITRParameters struct{}
