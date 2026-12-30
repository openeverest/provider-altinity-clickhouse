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
	"fmt"
	"slices"
	"strconv"
	"strings"

	chiv1 "github.com/altinity/clickhouse-operator/pkg/apis/clickhouse.altinity.com/v1"

	oecorev1 "github.com/openeverest/openeverest/api/v2/core/v1"
)

// supportedCrons lists the cron expressions the operator's schedules can run.
const supportedCrons = `every minute ("* * * * *"), hourly ("M * * * *"), every six hours ("M */6 * * *"), ` +
	`daily ("M H * * *"), weekly ("M H * * D"), or monthly ("M H D * *" with D from 1 to 28), in UTC`

var weekdays = []string{"SUN", "MON", "TUE", "WED", "THU", "FRI", "SAT"}

// parseBackupCron translates a cron expression into the period, day and time
// of day the operator schedules by. It fails on every expression the operator
// would run at other times than cron: in particular, the operator moves a
// monthly backup of the 31st to the last day of shorter months.
func parseBackupCron(cron string) (entry chiv1.BackupScheduleEntry, at string, err error) {
	unsupported := fmt.Errorf("the ClickHouse operator cannot run a schedule at %q; use %s", cron, supportedCrons)
	switch strings.ToLower(strings.TrimSpace(cron)) {
	case "@hourly":
		cron = "0 * * * *"
	case "@daily", "@midnight":
		cron = "0 0 * * *"
	case "@weekly":
		cron = "0 0 * * 0"
	case "@monthly":
		cron = "0 0 1 * *"
	}
	fields := strings.Fields(cron)
	if len(fields) != 5 || fields[3] != "*" {
		return entry, "", unsupported
	}
	minuteField, hourField, dayField, weekdayField := fields[0], fields[1], fields[2], fields[4]

	everyDay := dayField == "*" && weekdayField == "*"
	if minuteField == "*" && hourField == "*" && everyDay {
		return chiv1.BackupScheduleEntry{Period: chiv1.BackupPeriodMinute}, "", nil
	}
	minute, ok := cronNumber(minuteField, 0, 59)
	if !ok {
		return entry, "", unsupported
	}
	if hourField == "*" && everyDay {
		return chiv1.BackupScheduleEntry{Period: chiv1.BackupPeriodHour}, fmt.Sprintf("00:%02d", minute), nil
	}
	if first, ok := everySixHours(hourField); ok && everyDay {
		return chiv1.BackupScheduleEntry{Period: chiv1.BackupPeriod6Hours}, fmt.Sprintf("%02d:%02d", first, minute), nil
	}
	hour, ok := cronNumber(hourField, 0, 23)
	if !ok {
		return entry, "", unsupported
	}
	at = fmt.Sprintf("%02d:%02d", hour, minute)
	switch {
	case everyDay:
		return chiv1.BackupScheduleEntry{Period: chiv1.BackupPeriodDaily}, at, nil
	case dayField == "*":
		day, ok := cronNumber(weekdayField, 0, 7)
		if !ok {
			day = int32(slices.Index(weekdays, strings.ToUpper(weekdayField)))
		}
		if day < 0 {
			return entry, "", unsupported
		}
		day %= 7
		return chiv1.BackupScheduleEntry{Period: chiv1.BackupPeriodWeekly, Day: &day}, at, nil
	case weekdayField == "*":
		day, ok := cronNumber(dayField, 1, 28)
		if !ok {
			return entry, "", unsupported
		}
		return chiv1.BackupScheduleEntry{Period: chiv1.BackupPeriodMonthly, Day: &day}, at, nil
	default:
		return entry, "", unsupported
	}
}

func cronNumber(s string, lowest, highest int32) (int32, bool) {
	n, err := strconv.ParseUint(s, 10, 31)
	if err != nil || int32(n) < lowest || int32(n) > highest {
		return 0, false
	}
	return int32(n), true
}

// everySixHours returns the first of four hours that are six apart.
func everySixHours(field string) (int32, bool) {
	if field == "*/6" {
		return 0, true
	}
	hours := strings.Split(field, ",")
	if len(hours) != 4 {
		return 0, false
	}
	first, ok := cronNumber(hours[0], 0, 5)
	for i, s := range hours {
		hour, valid := cronNumber(s, 0, 23)
		ok = ok && valid && hour == first+int32(i)*6
	}
	return first, ok
}

// periodRules says, per period, how many backups cover a day at most, and how
// many a schedule keeps when it is to keep all. That is about a century: the
// operator needs a number, and adds that many periods to a point in time,
// which overflows for the largest ones.
var periodRules = map[chiv1.BackupPeriod]struct {
	perDay  float64
	keepAll int32
}{
	chiv1.BackupPeriodMinute:  {1440, 52_560_000},
	chiv1.BackupPeriodHour:    {24, 876_000},
	chiv1.BackupPeriod6Hours:  {4, 146_000},
	chiv1.BackupPeriodDaily:   {1, 36_500},
	chiv1.BackupPeriodWeekly:  {1.0 / 7, 5_200},
	chiv1.BackupPeriodMonthly: {1.0 / 28, 1_200},
}

// backupsToKeep translates the retention of a schedule into the number of
// backups the operator keeps. A duration becomes the number of backups the
// schedule takes in that time.
func backupsToKeep(period chiv1.BackupPeriod, retention *oecorev1.BackupScheduleRetention) (int32, error) {
	rules := periodRules[period]
	if retention == nil {
		return rules.keepAll, nil
	}
	if retention.Type != oecorev1.BackupScheduleRetentionTypeTime {
		if retention.Count == nil || *retention.Count < 1 {
			return 0, fmt.Errorf("retention.count must be at least 1")
		}
		return min(*retention.Count, rules.keepAll), nil
	}
	value, unit := retention.Duration, ""
	if value != "" {
		value, unit = value[:len(value)-1], value[len(value)-1:]
	}
	days := map[string]float64{"d": 1, "w": 7, "m": 31}[unit]
	n, err := strconv.ParseUint(value, 10, 31)
	if err != nil || n == 0 || days == 0 {
		return 0, fmt.Errorf(`retention.duration %q is not a number of days, weeks or months, such as "30d"`, retention.Duration)
	}
	if period == chiv1.BackupPeriodMonthly && unit == "m" {
		return min(int32(n), rules.keepAll), nil
	}
	keep := float64(n) * days * rules.perDay
	if keep >= float64(rules.keepAll) {
		return rules.keepAll, nil
	}
	whole := int32(keep)
	if float64(whole) < keep {
		whole++
	}
	return whole, nil
}
