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
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	commonv1alpha1 "github.com/openeverest/openeverest/api/v2/common/v1alpha1"
	corev1alpha1 "github.com/openeverest/openeverest/api/v2/core/v1alpha1"
	"github.com/openeverest/openeverest/provider-runtime/v2/controller"

	"github.com/openeverest/provider-altinity-clickhouse/internal/common"
)

func secretWith(name string, data map[string]string) *corev1.Secret {
	s := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "ns"}, Data: map[string][]byte{}}
	for k, v := range data {
		s.Data[k] = []byte(v)
	}
	return s
}

// credentialsSecret is the credentials Secret the provider wrote for the
// Instance named instanceName: the Instance controls it, as Apply requires
// of an object it updates.
func credentialsSecret(instanceName string, data map[string]string) *corev1.Secret {
	s := secretWith(credentialsSecretName(instanceName), data)
	s.OwnerReferences = []metav1.OwnerReference{instanceController(instanceName)}
	return s
}

// instanceController is the controller owner reference to the test Instance
// named name, which has no UID.
func instanceController(name string) metav1.OwnerReference {
	return metav1.OwnerReference{
		APIVersion: corev1alpha1.GroupVersion.String(), Kind: "Instance", Name: name, Controller: new(true),
	}
}

// controlledMeta is the metadata of an object named name the provider
// applied for the test Instance "db" in namespace "ns", which controls it.
func controlledMeta(name string) metav1.ObjectMeta {
	return metav1.ObjectMeta{
		Name: name, Namespace: "ns", OwnerReferences: []metav1.OwnerReference{instanceController("db")},
	}
}

func withUserSecretRef(instance *corev1alpha1.Instance, name string) *corev1alpha1.Instance {
	out := instance.DeepCopy()
	out.Spec.UserSecretRef = &commonv1alpha1.SecretRef{Name: name}
	return out
}

func TestEnsureCredentialsGeneratesAll(t *testing.T) {
	secret, err := ensureCredentials(newTestContext(t, newTestInstance("db", "ns", "")))
	require.NoError(t, err)

	assert.Equal(t, "admin", string(secret.Data[common.CredentialsKeyUsername]))
	for _, key := range []string{
		common.CredentialsKeyPassword,
		common.CredentialsKeyDefaultPassword,
		common.CredentialsKeyInterserverPassword,
		common.CredentialsKeyClusterSecret,
	} {
		assert.Len(t, secret.Data[key], 2*common.AppUserPasswordBytes, key)
	}
	assert.Equal(t, sha256Hex(secret.Data[common.CredentialsKeyPassword]), secret.Data[common.CredentialsKeyPasswordSHA256])
	assert.Equal(t, sha256Hex(secret.Data[common.CredentialsKeyDefaultPassword]), secret.Data[common.CredentialsKeyDefaultPasswordSHA256])
	assert.Equal(t, "1", string(secret.Data[common.CredentialsKeyRevision]))
	assert.Equal(t, "1", string(secret.Data[common.CredentialsKeyUserRevision]))
}

func TestEnsureCredentialsSeedsFromUserSecretRef(t *testing.T) {
	src := secretWith("seed", map[string]string{"username": "dba", "password": "correct-horse-battery"})
	c := newTestContext(t, withUserSecretRef(newTestInstance("db", "ns", ""), "seed"), src)

	secret, err := ensureCredentials(c)
	require.NoError(t, err)
	assert.Equal(t, "dba", string(secret.Data[common.CredentialsKeyUsername]))
	assert.Equal(t, "correct-horse-battery", string(secret.Data[common.CredentialsKeyPassword]))
	assert.NotEmpty(t, secret.Data[common.CredentialsKeyClusterSecret])

	// Seeding happens once: the source Secret no longer matters.
	src.Data["password"] = []byte("another-password-entirely")
	require.NoError(t, c.Client().Update(c.Context(), src))
	again, err := ensureCredentials(c)
	require.NoError(t, err)
	assert.Equal(t, "correct-horse-battery", string(again.Data[common.CredentialsKeyPassword]))
}

// cacheMissesSecret makes the cached (typed) client miss the named Secret, as
// right after Sync created it; unstructured reads reach the API server.
func cacheMissesSecret(name string) interceptor.Funcs {
	return interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if _, ok := obj.(*corev1.Secret); ok && key.Name == name {
				return apierrors.NewNotFound(corev1.Resource("secrets"), name)
			}
			return c.Get(ctx, key, obj, opts...)
		},
	}
}

// The CHI is rendered in the Sync that creates the credentials Secret, before
// the cache has it: it must still get the seeded user, and a later reconcile
// must not generate the credentials again.
func TestCredentialsAreReadPastTheCache(t *testing.T) {
	src := secretWith("seed", map[string]string{"username": "dba", "password": "correct-horse-battery"})
	c := newInterceptedTestContext(t, cacheMissesSecret(credentialsSecretName("db")),
		withUserSecretRef(newTestInstance("db", "ns", ""), "seed"), src)

	created, err := ensureCredentials(c)
	require.NoError(t, err)
	chi, err := buildCHI(c, replicasLayout(1))
	require.NoError(t, err)
	users := chi.Spec.Configuration.Users
	assert.True(t, users.Has("dba/password_sha256_hex"), "the seeded user, not the default one")
	assert.False(t, users.Has(common.AppUserName+"/password_sha256_hex"))
	assert.Equal(t, string(created.Data[common.CredentialsKeyRevision]),
		chi.Spec.Templates.PodTemplates[0].ObjectMeta.Annotations[common.AnnotationCredentialsRevision])

	generated := newInterceptedTestContext(t, cacheMissesSecret(credentialsSecretName("gen")), newTestInstance("gen", "ns", ""))
	first, err := ensureCredentials(generated)
	require.NoError(t, err)
	second, err := ensureCredentials(generated)
	require.NoError(t, err)
	assert.Equal(t, first.Data[common.CredentialsKeyPassword], second.Data[common.CredentialsKeyPassword])
	assert.Equal(t, first.Data[common.CredentialsKeyRevision], second.Data[common.CredentialsKeyRevision])
}

func TestEnsureCredentialsRotatesEditedPassword(t *testing.T) {
	c := newTestContext(t, newTestInstance("db", "ns", ""))
	first, err := ensureCredentials(c)
	require.NoError(t, err)

	edited := &corev1.Secret{}
	require.NoError(t, c.Get(edited, credentialsSecretName("db")))
	edited.Data[common.CredentialsKeyPassword] = []byte("rotated-password-123")
	require.NoError(t, c.Client().Update(c.Context(), edited))

	rotated, err := ensureCredentials(c)
	require.NoError(t, err)
	assert.Equal(t, sha256Hex([]byte("rotated-password-123")), rotated.Data[common.CredentialsKeyPasswordSHA256])
	for _, key := range []string{common.CredentialsKeyDefaultPassword, common.CredentialsKeyInterserverPassword, common.CredentialsKeyClusterSecret} {
		assert.Equal(t, first.Data[key], rotated.Data[key], "%s is kept", key)
	}
	assert.Equal(t, "2", string(rotated.Data[common.CredentialsKeyRevision]))
	assert.Equal(t, "2", string(rotated.Data[common.CredentialsKeyUserRevision]))

	// Nothing changed: no new revision.
	again, err := ensureCredentials(c)
	require.NoError(t, err)
	assert.Equal(t, "2", string(again.Data[common.CredentialsKeyRevision]))
}

func TestEnsureCredentialsCompletesEarlierSecret(t *testing.T) {
	// A Secret written before the default, replication and cluster credentials existed.
	earlier := credentialsSecret("db", map[string]string{
		"username": "admin", "password": "existing-password-0123", "password_sha256_hex": "stale",
	})
	secret, err := ensureCredentials(newTestContext(t, newTestInstance("db", "ns", ""), earlier))
	require.NoError(t, err)

	assert.Equal(t, "existing-password-0123", string(secret.Data[common.CredentialsKeyPassword]))
	assert.Equal(t, sha256Hex([]byte("existing-password-0123")), secret.Data[common.CredentialsKeyPasswordSHA256])
	assert.NotEmpty(t, secret.Data[common.CredentialsKeyDefaultPassword])
	assert.NotEmpty(t, secret.Data[common.CredentialsKeyInterserverPassword])
	assert.NotEmpty(t, secret.Data[common.CredentialsKeyClusterSecret])
	assert.Equal(t, "1", string(secret.Data[common.CredentialsKeyRevision]), "the pods roll for the new credentials")
}

// The provider generating credentials is not the user changing theirs.
func TestEnsureCredentialsGeneratedKeysKeepUserRevision(t *testing.T) {
	current := credentialsSecret("db", map[string]string{
		"username": "admin", "applied_username": "admin",
		"password": "existing-password-0123", "password_sha256_hex": string(sha256Hex([]byte("existing-password-0123"))),
		"revision": "4", "user_revision": "3",
	})
	secret, err := ensureCredentials(newTestContext(t, newTestInstance("db", "ns", ""), current))
	require.NoError(t, err)
	assert.Equal(t, "5", string(secret.Data[common.CredentialsKeyRevision]))
	assert.Equal(t, "3", string(secret.Data[common.CredentialsKeyUserRevision]))
}

func TestValidateCredentials(t *testing.T) {
	for name, tc := range map[string]struct {
		data    map[string]string
		wantErr string
	}{
		"valid":                 {map[string]string{"password": "long-enough-password"}, ""},
		"custom username":       {map[string]string{"username": "dba_1", "password": "long-enough-password"}, ""},
		"short password":        {map[string]string{"password": "short"}, "at least 12 characters"},
		"missing password":      {map[string]string{"username": "dba"}, "at least 12 characters"},
		"reserved username":     {map[string]string{"username": "default", "password": "long-enough-password"}, "reserved"},
		"backup sidecars' user": {map[string]string{"username": common.BackupUser, "password": "long-enough-password"}, "reserved"},
		"invalid username":      {map[string]string{"username": "dba-1", "password": "long-enough-password"}, "must start with a letter"},
	} {
		t.Run(name, func(t *testing.T) {
			seeded := withUserSecretRef(newTestInstance("db", "ns", ""), "seed")
			errs, err := New().ValidateReferences(newTestContext(t, seeded, secretWith("seed", tc.data)))
			require.NoError(t, err)
			// An edited credentials Secret is held to the same rules.
			edited, err := New().ValidateReferences(newTestContext(t, newTestInstance("db", "ns", ""),
				credentialsSecret("db", tc.data)))
			require.NoError(t, err)
			if tc.wantErr == "" {
				assert.Empty(t, errs)
				assert.Empty(t, edited)
				return
			}
			require.Len(t, errs, 1)
			assert.Equal(t, "spec.userSecretRef.name", errs[0].Field)
			assert.Contains(t, errs[0].Detail, tc.wantErr)
			require.Len(t, edited, 1)
			assert.Equal(t, "spec.userSecretRef", edited[0].Field)
			assert.Contains(t, edited[0].Detail, tc.wantErr)
		})
	}
}

func TestBuildCHIHardensAuthentication(t *testing.T) {
	creds := credentialsSecret("db", map[string]string{
		"username": "dba", "password": "long-enough-password", "password_sha256_hex": "h",
		"default_password_sha256_hex": "d", "interserver_password": "i", "cluster_secret": "s",
		"revision": "7",
	})
	c := newTestContext(t, newTestInstance("db", "ns", ""), creds)

	chi, err := buildCHI(c, replicasLayout(2))
	require.NoError(t, err)

	users := chi.Spec.Configuration.Users
	assert.Equal(t, common.CredentialsKeyPasswordSHA256, users.Get("dba/password_sha256_hex").GetSecretKeyRef().Key)
	assert.False(t, users.Has("admin/password_sha256_hex"), "the custom username replaces admin")
	assert.Equal(t, common.CredentialsKeyDefaultPasswordSHA256, users.Get("default/password_sha256_hex").GetSecretKeyRef().Key)

	settings := chi.Spec.Configuration.Settings
	assert.Equal(t, common.InterserverUser, settings.Get("interserver_http_credentials/user").String())
	assert.Equal(t, common.CredentialsKeyInterserverPassword, settings.Get("interserver_http_credentials/password").GetSecretKeyRef().Key)

	cluster := chi.Spec.Configuration.Clusters[0]
	require.NotNil(t, cluster.Secret)
	assert.Equal(t, common.CredentialsKeyClusterSecret, cluster.Secret.ValueFrom.SecretKeyRef.Key)

	// A counter, not a digest: nothing derived from a password leaves the Secret.
	assert.Equal(t, "7", chi.Spec.Templates.PodTemplates[0].ObjectMeta.Annotations[common.AnnotationCredentialsRevision])
}

// Rotating the admin password is a user change: applied (rolling the pods)
// without waiting for maintenance approval.
func TestRolloutAppliesPasswordRotation(t *testing.T) {
	instance := newTestInstance("db", "ns", "")
	_, first := syncStandalone(t, instance, completedCHI())
	state := persisted(t, first, rolloutStateName("db"))
	creds := persisted(t, first, credentialsSecretName("db"))

	creds.Data["password"] = []byte("rotated-password-123")
	applied, c := syncStandalone(t, instance, completedCHI(), state, creds)

	require.Len(t, applied, 1)
	assert.Empty(t, c.GetPendingMaintenance())
	assert.Equal(t, "2", applied[0].Spec.Templates.PodTemplates[0].ObjectMeta.Annotations[common.AnnotationCredentialsRevision], "the pods roll")
}

// persisted returns a fresh copy of a Secret written during a sync, to seed
// the next sync with the cluster state as it was left.
func persisted(t *testing.T, c *controller.Context, name string) *corev1.Secret {
	t.Helper()
	written := &corev1.Secret{}
	require.NoError(t, c.Get(written, name))
	return &corev1.Secret{ObjectMeta: metav1.ObjectMeta{
		Name: written.Name, Namespace: written.Namespace, OwnerReferences: written.OwnerReferences,
	}, Data: written.Data}
}

// The UI saves each create-form field under its path as a key of the
// Secret's data; a field without one is saved under a generated key the
// provider never reads (#84). Every field must write a key of the secret's
// schema, and the form must ask for what the provider accepts.
func TestUserSecretCreateFormWritesTheKeysTheProviderReads(t *testing.T) {
	user := testProvider(t).Spec.Secrets["user"]
	require.NotNil(t, user.UISchema)
	var form struct {
		Components map[string]struct {
			Path       string `json:"path"`
			Validation struct {
				Required bool `json:"required"`
				Min      *int `json:"min"`
				Regex    *struct {
					Pattern string `json:"pattern"`
				} `json:"regex"`
			} `json:"validation"`
		} `json:"components"`
	}
	require.NoError(t, json.Unmarshal(user.UISchema.Raw, &form))
	var schema struct {
		OpenAPIV3Schema struct {
			Properties map[string]any `json:"properties"`
		} `json:"openAPIV3Schema"`
	}
	raw, err := json.Marshal(user.ParametersSchema)
	require.NoError(t, err)
	require.NoError(t, json.Unmarshal(raw, &schema))

	written := map[string]bool{}
	for name, field := range form.Components {
		require.NotEmpty(t, field.Path, "field %s has no path", name)
		assert.Contains(t, schema.OpenAPIV3Schema.Properties, field.Path, "field %s", name)
		written[field.Path] = true
	}
	assert.True(t, written[common.CredentialsKeyUsername])
	assert.True(t, written[common.CredentialsKeyPassword])

	password := form.Components["password"].Validation
	assert.True(t, password.Required)
	require.NotNil(t, password.Min)
	assert.Equal(t, common.MinPasswordLength, *password.Min)

	username := form.Components["username"].Validation
	require.NotNil(t, username.Regex)
	assert.Equal(t, usernamePattern.String(), username.Regex.Pattern)
}
