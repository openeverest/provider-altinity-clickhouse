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
	"testing"

	chiv1 "github.com/altinity/clickhouse-operator/pkg/apis/clickhouse.altinity.com/v1"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/utils/ptr"

	oecorev1 "github.com/openeverest/openeverest/api/v2/core/v1"
)

func TestParseBackupCron(t *testing.T) {
	entry := func(period chiv1.BackupPeriod, day ...int32) chiv1.BackupScheduleEntry {
		out := chiv1.BackupScheduleEntry{Period: period}
		if len(day) > 0 {
			out.Day = &day[0]
		}
		return out
	}
	for cron, want := range map[string]struct {
		entry chiv1.BackupScheduleEntry
		at    string
	}{
		"* * * * *":         {entry(chiv1.BackupPeriodMinute), ""},
		"15 * * * *":        {entry(chiv1.BackupPeriodHour), "00:15"},
		"5 */6 * * *":       {entry(chiv1.BackupPeriod6Hours), "00:05"},
		"5 2,8,14,20 * * *": {entry(chiv1.BackupPeriod6Hours), "02:05"},
		" 30  3 * * * ":     {entry(chiv1.BackupPeriodDaily), "03:30"},
		"0 1 * * 0":         {entry(chiv1.BackupPeriodWeekly, 0), "01:00"},
		"0 1 * * 7":         {entry(chiv1.BackupPeriodWeekly, 0), "01:00"},
		"0 1 * * sat":       {entry(chiv1.BackupPeriodWeekly, 6), "01:00"},
		"0 1 28 * *":        {entry(chiv1.BackupPeriodMonthly, 28), "01:00"},
		"@daily":            {entry(chiv1.BackupPeriodDaily), "00:00"},
	} {
		got, at, err := parseBackupCron(cron)
		require.NoError(t, err, cron)
		assert.Equal(t, want.entry, got, cron)
		assert.Equal(t, want.at, at, cron)
	}
	for _, cron := range []string{
		"", "0 1 * *", "0 1 * * * *", "*/5 * * * *", "0 */4 * * *", "0 2,8,14 * * *", "0 6,12,18,24 * * *",
		"0 1 29 * *", "0 1 0 * *", "0 1 1 * 1", "0 1 1 6 *", "60 1 * * *", "0 24 * * *", "0 1 * * 8", "0 1 * * 1-5",
		"* 1 * * *", "@yearly", "0 1 * * X", "-1 1 * * *",
	} {
		_, _, err := parseBackupCron(cron)
		assert.Error(t, err, cron)
	}
}

func TestBackupsToKeep(t *testing.T) {
	count := func(n int32) *oecorev1.BackupScheduleRetention {
		return &oecorev1.BackupScheduleRetention{Type: oecorev1.BackupScheduleRetentionTypeCount, Count: ptr.To(n)}
	}
	last := func(d string) *oecorev1.BackupScheduleRetention {
		return &oecorev1.BackupScheduleRetention{Type: oecorev1.BackupScheduleRetentionTypeTime, Duration: d}
	}
	for _, tc := range []struct {
		period    chiv1.BackupPeriod
		retention *oecorev1.BackupScheduleRetention
		want      int32
	}{
		{chiv1.BackupPeriodDaily, nil, 36500},
		{chiv1.BackupPeriodDaily, count(7), 7},
		{chiv1.BackupPeriodDaily, count(2147483647), 36500},
		{chiv1.BackupPeriodDaily, last("7d"), 7},
		{chiv1.BackupPeriodDaily, last("1m"), 31},
		{chiv1.BackupPeriodHour, last("2d"), 48},
		{chiv1.BackupPeriod6Hours, last("1w"), 28},
		{chiv1.BackupPeriodWeekly, last("10d"), 2},
		{chiv1.BackupPeriodWeekly, last("4w"), 4},
		{chiv1.BackupPeriodMonthly, last("1d"), 1},
		{chiv1.BackupPeriodMonthly, last("12m"), 12},
		{chiv1.BackupPeriodMinute, last("999999999m"), 52560000},
	} {
		got, err := backupsToKeep(tc.period, tc.retention)
		require.NoError(t, err)
		assert.Equal(t, tc.want, got, "%s %+v", tc.period, tc.retention)
	}
	for _, retention := range []*oecorev1.BackupScheduleRetention{count(0), {Type: oecorev1.BackupScheduleRetentionTypeCount}, last(""), last("0d"), last("5h"), last("d")} {
		_, err := backupsToKeep(chiv1.BackupPeriodDaily, retention)
		assert.Error(t, err, "%+v", retention)
	}
}
