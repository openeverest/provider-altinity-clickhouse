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
