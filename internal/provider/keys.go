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
	"github.com/openeverest/openeverest/provider-runtime/v2/controller"

	"github.com/openeverest/provider-altinity-clickhouse/internal/common"
)

// The labels and annotations private to this provider, under
// altinity-clickhouse.providers.openeverest.io/. openeverest.io/ and the
// domains of the core API groups belong to core.
var (
	// backupConfigLabel and backupStorageLabel mark the provider's backup
	// configuration Secrets, and the storage each one is for.
	backupConfigLabel  = controller.PrivateKey(common.ProviderName, "backup-config")
	backupStorageLabel = controller.PrivateKey(common.ProviderName, "backup-storage")

	// backupUserAppliedAnnotation records, on the operator's credentials
	// Secret, when the sidecars' configuration first named the backup user.
	backupUserAppliedAnnotation = controller.PrivateKey(common.ProviderName, "backup-user-applied-at")

	// backupConfigAppliedAnnotation records, on a Restore, when the sidecars'
	// configuration for it was applied.
	backupConfigAppliedAnnotation = controller.PrivateKey(common.ProviderName, "backup-config-applied-at")

	// credentialsRevisionAnnotation on the ClickHouse pod template changes
	// with any credential, rolling the pods: the operator passes passwords as
	// environment variables, read only at start-up.
	credentialsRevisionAnnotation = controller.PrivateKey(common.ProviderName, "credentials-revision")
)
