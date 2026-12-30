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

	"github.com/stretchr/testify/assert"

	"github.com/openeverest/openeverest/api/v2/contract"
)

// The keys are stored on objects in the cluster: changing one orphans what
// earlier releases wrote.
func TestPrivateKeys(t *testing.T) {
	for key, want := range map[string]string{
		backupConfigLabel:             "altinity-clickhouse.providers.openeverest.io/backup-config",
		backupStorageLabel:            "altinity-clickhouse.providers.openeverest.io/backup-storage",
		backupUserAppliedAnnotation:   "altinity-clickhouse.providers.openeverest.io/backup-user-applied-at",
		backupPathAppliedAnnotation:   "altinity-clickhouse.providers.openeverest.io/backup-path-applied",
		scheduleNameAnnotation:        "altinity-clickhouse.providers.openeverest.io/schedule-name",
		scheduleStorageAnnotation:     "altinity-clickhouse.providers.openeverest.io/schedule-storage",
		lastMirroredAnnotation:        "altinity-clickhouse.providers.openeverest.io/last-mirrored",
		credentialsRevisionAnnotation: "altinity-clickhouse.providers.openeverest.io/credentials-revision",
	} {
		assert.Equal(t, want, key)
		assert.False(t, contract.IsCoreKey(key), "%s is a key core owns", key)
	}
}
