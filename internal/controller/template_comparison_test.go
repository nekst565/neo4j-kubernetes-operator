/*
Copyright 2025.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package controller

import (
	"context"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/tools/record"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"

	neo4jv1alpha1 "github.com/neo4j-partners/neo4j-kubernetes-operator/api/v1alpha1"
	"github.com/neo4j-partners/neo4j-kubernetes-operator/internal/resources"
	"github.com/stretchr/testify/assert"
)

func TestIsTemplateChangeSignificant(t *testing.T) {
	// Set up logger for tests
	ctrl.SetLogger(zap.New(zap.UseDevMode(true)))
	ctx := context.Background()

	reconciler := &Neo4jEnterpriseClusterReconciler{
		Scheme: runtime.NewScheme(),
	}

	// Helper function to create a basic pod template
	createBasicTemplate := func() corev1.PodTemplateSpec {
		return corev1.PodTemplateSpec{
			ObjectMeta: metav1.ObjectMeta{
				Labels: map[string]string{
					"app": "neo4j",
				},
			},
			Spec: corev1.PodSpec{
				ServiceAccountName: "neo4j-sa",
				Containers: []corev1.Container{
					{
						Name:  "neo4j",
						Image: "neo4j:5.26.0-enterprise",
						Resources: corev1.ResourceRequirements{
							Limits: corev1.ResourceList{
								corev1.ResourceMemory: resource.MustParse("1Gi"),
								corev1.ResourceCPU:    resource.MustParse("500m"),
							},
						},
						Env: []corev1.EnvVar{
							{Name: "NEO4J_AUTH", Value: "neo4j/admin123"},
							{Name: "NEO4J_EDITION", Value: "enterprise"},
						},
					},
				},
				Volumes: []corev1.Volume{
					{
						Name: "data",
						VolumeSource: corev1.VolumeSource{
							EmptyDir: &corev1.EmptyDirVolumeSource{},
						},
					},
				},
			},
		}
	}

	t.Run("should skip template updates during cluster formation for identical templates", func(t *testing.T) {
		template := createBasicTemplate()

		// StatefulSet not ready (simulating cluster formation)
		sts := &appsv1.StatefulSet{
			Spec: appsv1.StatefulSetSpec{
				Replicas: int32Ptr(3),
			},
			Status: appsv1.StatefulSetStatus{
				ReadyReplicas: 1, // Not all replicas ready
			},
		}

		// Identical templates should not trigger update during formation
		significant := reconciler.isTemplateChangeSignificant(ctx, template, template, sts)
		assert.False(t, significant, "Identical templates should not be considered significant during cluster formation")
	})

	t.Run("should allow critical changes during cluster formation", func(t *testing.T) {
		currentTemplate := createBasicTemplate()
		desiredTemplate := createBasicTemplate()

		// Change image (critical change)
		desiredTemplate.Spec.Containers[0].Image = "neo4j:2025.01.0-enterprise"

		sts := &appsv1.StatefulSet{
			Spec: appsv1.StatefulSetSpec{
				Replicas: int32Ptr(3),
			},
			Status: appsv1.StatefulSetStatus{
				ReadyReplicas: 1, // Not all replicas ready
			},
		}

		significant := reconciler.isTemplateChangeSignificant(ctx, currentTemplate, desiredTemplate, sts)
		assert.True(t, significant, "Image changes should be considered critical during cluster formation")
	})

	t.Run("should allow non-critical changes in stable clusters", func(t *testing.T) {
		currentTemplate := createBasicTemplate()
		desiredTemplate := createBasicTemplate()

		// Change environment variable (non-critical change)
		desiredTemplate.Spec.Containers[0].Env = append(desiredTemplate.Spec.Containers[0].Env,
			corev1.EnvVar{Name: "NEO4J_DEBUG", Value: "true"})

		sts := &appsv1.StatefulSet{
			Spec: appsv1.StatefulSetSpec{
				Replicas: int32Ptr(3),
			},
			Status: appsv1.StatefulSetStatus{
				ReadyReplicas: 3, // All replicas ready (stable cluster)
			},
		}

		significant := reconciler.isTemplateChangeSignificant(ctx, currentTemplate, desiredTemplate, sts)
		assert.True(t, significant, "Environment changes should be allowed in stable clusters")
	})

	t.Run("should reject non-critical changes during cluster formation", func(t *testing.T) {
		currentTemplate := createBasicTemplate()
		desiredTemplate := createBasicTemplate()

		// Change environment variable (non-critical change)
		desiredTemplate.Spec.Containers[0].Env = append(desiredTemplate.Spec.Containers[0].Env,
			corev1.EnvVar{Name: "NEO4J_DEBUG", Value: "true"})

		sts := &appsv1.StatefulSet{
			Spec: appsv1.StatefulSetSpec{
				Replicas: int32Ptr(3),
			},
			Status: appsv1.StatefulSetStatus{
				ReadyReplicas: 1, // Not all replicas ready (forming)
			},
		}

		significant := reconciler.isTemplateChangeSignificant(ctx, currentTemplate, desiredTemplate, sts)
		assert.False(t, significant, "Non-critical changes should be rejected during cluster formation")
	})

	t.Run("should detect resource changes as critical", func(t *testing.T) {
		currentTemplate := createBasicTemplate()
		desiredTemplate := createBasicTemplate()

		// Change memory limit (critical change)
		desiredTemplate.Spec.Containers[0].Resources.Limits[corev1.ResourceMemory] = resource.MustParse("2Gi")

		sts := &appsv1.StatefulSet{
			Spec: appsv1.StatefulSetSpec{
				Replicas: int32Ptr(3),
			},
			Status: appsv1.StatefulSetStatus{
				ReadyReplicas: 1, // Not all replicas ready
			},
		}

		significant := reconciler.isTemplateChangeSignificant(ctx, currentTemplate, desiredTemplate, sts)
		assert.True(t, significant, "Resource changes should be considered critical")
	})

	t.Run("should detect service account changes as critical", func(t *testing.T) {
		currentTemplate := createBasicTemplate()
		desiredTemplate := createBasicTemplate()

		// Change service account (critical for RBAC)
		desiredTemplate.Spec.ServiceAccountName = "different-sa"

		sts := &appsv1.StatefulSet{
			Spec: appsv1.StatefulSetSpec{
				Replicas: int32Ptr(3),
			},
			Status: appsv1.StatefulSetStatus{
				ReadyReplicas: 1, // Not all replicas ready
			},
		}

		significant := reconciler.isTemplateChangeSignificant(ctx, currentTemplate, desiredTemplate, sts)
		assert.True(t, significant, "Service account changes should be considered critical")
	})
}

func TestExpandStatefulSetPVCs(t *testing.T) {
	scheme := runtime.NewScheme()
	assert.NoError(t, clientgoscheme.AddToScheme(scheme))
	assert.NoError(t, appsv1.AddToScheme(scheme))
	assert.NoError(t, corev1.AddToScheme(scheme))

	statefulSet := &appsv1.StatefulSet{
		ObjectMeta: metav1.ObjectMeta{Name: "demo-server", Namespace: "default"},
	}
	pvc0 := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Name: "data-demo-server-0", Namespace: "default"},
		Spec: corev1.PersistentVolumeClaimSpec{
			Resources: corev1.VolumeResourceRequirements{
				Requests: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("10Gi")},
			},
		},
	}
	pvc1 := pvc0.DeepCopy()
	pvc1.Name = "data-demo-server-1"
	otherPVC := pvc0.DeepCopy()
	otherPVC.Name = "data-other-server-0"

	reconciler := &Neo4jEnterpriseClusterReconciler{
		Client: fake.NewClientBuilder().WithScheme(scheme).WithObjects(statefulSet, pvc0, pvc1, otherPVC).Build(),
	}

	expanded, err := reconciler.expandStatefulSetPVCs(context.Background(), statefulSet, resources.DataVolume, resource.MustParse("20Gi"))
	assert.NoError(t, err)
	assert.Equal(t, 2, expanded)

	updatedPVC := &corev1.PersistentVolumeClaim{}
	assert.NoError(t, reconciler.Get(context.Background(), client.ObjectKey{Name: "data-demo-server-0", Namespace: "default"}, updatedPVC))
	updatedSize := updatedPVC.Spec.Resources.Requests[corev1.ResourceStorage]
	assert.Equal(t, 0, updatedSize.Cmp(resource.MustParse("20Gi")))

	unchangedPVC := &corev1.PersistentVolumeClaim{}
	assert.NoError(t, reconciler.Get(context.Background(), client.ObjectKey{Name: "data-other-server-0", Namespace: "default"}, unchangedPVC))
	unchangedSize := unchangedPVC.Spec.Resources.Requests[corev1.ResourceStorage]
	assert.Equal(t, 0, unchangedSize.Cmp(resource.MustParse("10Gi")))
}

// TestExpandStatefulSetPVCs_LegacyFallbackOrdinalCheck verifies that when two cluster names
// share a prefix (e.g. "demo" and "demo-extra") the name-prefix fallback does NOT confuse
// PVCs from the longer-named cluster with those of the shorter-named one.
//
//	StatefulSet "demo-server"       → PVCs: data-demo-server-0, data-demo-server-1
//	StatefulSet "demo-extra-server" → PVCs: data-demo-extra-server-0
//
// The prefix "data-demo-server-" should NOT match "data-demo-extra-server-0" because the
// suffix "extra-server-0" is not a valid integer ordinal.
func TestExpandStatefulSetPVCs_LegacyFallbackOrdinalCheck(t *testing.T) {
	scheme := runtime.NewScheme()
	assert.NoError(t, clientgoscheme.AddToScheme(scheme))
	assert.NoError(t, corev1.AddToScheme(scheme))

	// STS for "demo" cluster — no cluster label (legacy scenario)
	demosts := &appsv1.StatefulSet{
		ObjectMeta: metav1.ObjectMeta{Name: "demo-server", Namespace: "default"},
	}

	// PVCs for "demo" cluster
	demoPVC0 := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Name: "data-demo-server-0", Namespace: "default"},
		Spec: corev1.PersistentVolumeClaimSpec{
			Resources: corev1.VolumeResourceRequirements{
				Requests: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("10Gi")},
			},
		},
	}
	demoPVC1 := demoPVC0.DeepCopy()
	demoPVC1.Name = "data-demo-server-1"

	// PVC for "demo-extra" cluster — name starts with the same prefix "data-demo-server-"
	// followed by a non-integer fragment, so it must NOT be matched.
	collisionPVC := demoPVC0.DeepCopy()
	collisionPVC.Name = "data-demo-server-extra-0"

	reconciler := &Neo4jEnterpriseClusterReconciler{
		Client: fake.NewClientBuilder().WithScheme(scheme).WithObjects(demosts, demoPVC0, demoPVC1, collisionPVC).Build(),
	}

	expanded, err := reconciler.expandStatefulSetPVCs(context.Background(), demosts, resources.DataVolume, resource.MustParse("20Gi"))
	assert.NoError(t, err)
	// Only demoPVC0 and demoPVC1 should be expanded; collisionPVC must be skipped.
	assert.Equal(t, 2, expanded)

	// collisionPVC must remain at its original size
	unchanged := &corev1.PersistentVolumeClaim{}
	assert.NoError(t, reconciler.Get(context.Background(), client.ObjectKey{Name: "data-demo-server-extra-0", Namespace: "default"}, unchanged))
	unchangedSize := unchanged.Spec.Resources.Requests[corev1.ResourceStorage]
	assert.Equal(t, 0, unchangedSize.Cmp(resource.MustParse("10Gi")))
}

func TestReconcileStatefulSetStorageExpansion(t *testing.T) {
	scheme := runtime.NewScheme()
	assert.NoError(t, clientgoscheme.AddToScheme(scheme))
	assert.NoError(t, appsv1.AddToScheme(scheme))
	assert.NoError(t, corev1.AddToScheme(scheme))
	assert.NoError(t, storagev1.AddToScheme(scheme))
	assert.NoError(t, neo4jv1alpha1.AddToScheme(scheme))

	cluster := &neo4jv1alpha1.Neo4jEnterpriseCluster{
		ObjectMeta: metav1.ObjectMeta{Name: "demo", Namespace: "default"},
	}
	currentStatefulSet := &appsv1.StatefulSet{
		ObjectMeta: metav1.ObjectMeta{Name: "demo-server", Namespace: "default"},
		Spec: appsv1.StatefulSetSpec{
			VolumeClaimTemplates: []corev1.PersistentVolumeClaim{
				{
					ObjectMeta: metav1.ObjectMeta{Name: resources.DataVolume},
					Spec: corev1.PersistentVolumeClaimSpec{
						StorageClassName: stringPtr("expandable"),
						Resources: corev1.VolumeResourceRequirements{
							Requests: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("10Gi")},
						},
					},
				},
			},
		},
	}
	desiredStatefulSet := currentStatefulSet.DeepCopy()
	desiredStatefulSet.Spec.VolumeClaimTemplates[0].Spec.Resources.Requests[corev1.ResourceStorage] = resource.MustParse("20Gi")
	pvc := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Name: "data-demo-server-0", Namespace: "default"},
		Spec: corev1.PersistentVolumeClaimSpec{
			Resources: corev1.VolumeResourceRequirements{
				Requests: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("10Gi")},
			},
		},
	}
	storageClass := &storagev1.StorageClass{
		ObjectMeta:           metav1.ObjectMeta{Name: "expandable"},
		AllowVolumeExpansion: testBoolPtr(true),
	}

	reconciler := &Neo4jEnterpriseClusterReconciler{
		Client:   fake.NewClientBuilder().WithScheme(scheme).WithObjects(cluster, currentStatefulSet, pvc, storageClass).Build(),
		Recorder: record.NewFakeRecorder(10),
	}

	expanded, err := reconciler.reconcileStatefulSetStorageExpansion(context.Background(), cluster, desiredStatefulSet, resources.DataVolume)
	assert.NoError(t, err)
	assert.True(t, expanded)

	updatedPVC := &corev1.PersistentVolumeClaim{}
	assert.NoError(t, reconciler.Get(context.Background(), client.ObjectKey{Name: "data-demo-server-0", Namespace: "default"}, updatedPVC))
	updatedSize := updatedPVC.Spec.Resources.Requests[corev1.ResourceStorage]
	assert.Equal(t, 0, updatedSize.Cmp(resource.MustParse("20Gi")))

	deletedStatefulSet := &appsv1.StatefulSet{}
	err = reconciler.Get(context.Background(), client.ObjectKey{Name: "demo-server", Namespace: "default"}, deletedStatefulSet)
	assert.Error(t, err)
}

func TestReconcileStatefulSetStorageExpansionRejectsShrink(t *testing.T) {
	scheme := runtime.NewScheme()
	assert.NoError(t, clientgoscheme.AddToScheme(scheme))
	assert.NoError(t, appsv1.AddToScheme(scheme))
	assert.NoError(t, corev1.AddToScheme(scheme))
	assert.NoError(t, neo4jv1alpha1.AddToScheme(scheme))

	cluster := &neo4jv1alpha1.Neo4jEnterpriseCluster{
		ObjectMeta: metav1.ObjectMeta{Name: "demo", Namespace: "default"},
	}
	currentStatefulSet := &appsv1.StatefulSet{
		ObjectMeta: metav1.ObjectMeta{Name: "demo-server", Namespace: "default"},
		Spec: appsv1.StatefulSetSpec{
			VolumeClaimTemplates: []corev1.PersistentVolumeClaim{
				{
					ObjectMeta: metav1.ObjectMeta{Name: resources.DataVolume},
					Spec: corev1.PersistentVolumeClaimSpec{
						StorageClassName: stringPtr("expandable"),
						Resources: corev1.VolumeResourceRequirements{
							Requests: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("20Gi")},
						},
					},
				},
			},
		},
	}
	desiredStatefulSet := currentStatefulSet.DeepCopy()
	desiredStatefulSet.Spec.VolumeClaimTemplates[0].Spec.Resources.Requests[corev1.ResourceStorage] = resource.MustParse("10Gi")

	reconciler := &Neo4jEnterpriseClusterReconciler{
		Client:   fake.NewClientBuilder().WithScheme(scheme).WithObjects(cluster, currentStatefulSet).Build(),
		Recorder: record.NewFakeRecorder(10),
	}

	expanded, err := reconciler.reconcileStatefulSetStorageExpansion(context.Background(), cluster, desiredStatefulSet, resources.DataVolume)
	assert.Error(t, err)
	assert.False(t, expanded)
	assert.Contains(t, err.Error(), "shrinking storage")
}

func stringPtr(value string) *string {
	return &value
}

func testBoolPtr(value bool) *bool {
	return &value
}

func TestHasCriticalTemplateChanges(t *testing.T) {
	reconciler := &Neo4jEnterpriseClusterReconciler{}

	t.Run("image changes should be critical", func(t *testing.T) {
		current := corev1.PodTemplateSpec{
			Spec: corev1.PodSpec{
				Containers: []corev1.Container{
					{Name: "neo4j", Image: "neo4j:5.26.0-enterprise"},
				},
			},
		}
		desired := corev1.PodTemplateSpec{
			Spec: corev1.PodSpec{
				Containers: []corev1.Container{
					{Name: "neo4j", Image: "neo4j:2025.01.0-enterprise"},
				},
			},
		}

		critical := reconciler.hasCriticalTemplateChanges(current, desired)
		assert.True(t, critical, "Image changes should be critical")
	})

	t.Run("container count changes should be critical", func(t *testing.T) {
		current := corev1.PodTemplateSpec{
			Spec: corev1.PodSpec{
				Containers: []corev1.Container{
					{Name: "neo4j", Image: "neo4j:5.26.0-enterprise"},
				},
			},
		}
		desired := corev1.PodTemplateSpec{
			Spec: corev1.PodSpec{
				Containers: []corev1.Container{
					{Name: "neo4j", Image: "neo4j:5.26.0-enterprise"},
					{Name: "sidecar", Image: "sidecar:latest"},
				},
			},
		}

		critical := reconciler.hasCriticalTemplateChanges(current, desired)
		assert.True(t, critical, "Container count changes should be critical")
	})

	t.Run("identical templates should not be critical", func(t *testing.T) {
		template := corev1.PodTemplateSpec{
			Spec: corev1.PodSpec{
				ServiceAccountName: "neo4j-sa",
				Containers: []corev1.Container{
					{
						Name:  "neo4j",
						Image: "neo4j:5.26.0-enterprise",
						Resources: corev1.ResourceRequirements{
							Limits: corev1.ResourceList{
								corev1.ResourceMemory: resource.MustParse("1Gi"),
							},
						},
					},
				},
			},
		}

		critical := reconciler.hasCriticalTemplateChanges(template, template)
		assert.False(t, critical, "Identical templates should not be critical")
	})
}

func TestResourcesEqual(t *testing.T) {
	reconciler := &Neo4jEnterpriseClusterReconciler{}

	t.Run("identical resources should be equal", func(t *testing.T) {
		resources := corev1.ResourceRequirements{
			Limits: corev1.ResourceList{
				corev1.ResourceMemory: resource.MustParse("1Gi"),
				corev1.ResourceCPU:    resource.MustParse("500m"),
			},
		}

		equal := reconciler.resourcesEqual(resources, resources)
		assert.True(t, equal, "Identical resources should be equal")
	})

	t.Run("different memory limits should not be equal", func(t *testing.T) {
		current := corev1.ResourceRequirements{
			Limits: corev1.ResourceList{
				corev1.ResourceMemory: resource.MustParse("1Gi"),
			},
		}
		desired := corev1.ResourceRequirements{
			Limits: corev1.ResourceList{
				corev1.ResourceMemory: resource.MustParse("2Gi"),
			},
		}

		equal := reconciler.resourcesEqual(current, desired)
		assert.False(t, equal, "Different memory limits should not be equal")
	})

	t.Run("missing vs present resources should not be equal", func(t *testing.T) {
		current := corev1.ResourceRequirements{}
		desired := corev1.ResourceRequirements{
			Limits: corev1.ResourceList{
				corev1.ResourceMemory: resource.MustParse("1Gi"),
			},
		}

		equal := reconciler.resourcesEqual(current, desired)
		assert.False(t, equal, "Missing vs present resources should not be equal")
	})
}

// TestEnvVarsEqual validates the subset-based comparison semantics for envVarsEqual.
//
// The key invariant: every env var the cluster controller *wants* (desired) must be present
// in the current StatefulSet with the correct value.  Extra env vars in current (added by
// the Neo4jPlugin controller, fleet management reconciler, etc.) must NOT trigger a
// "significant change", otherwise the cluster controller would oscillate with the plugin
// controller by overwriting the StatefulSet on every reconcile.
func TestEnvVarsEqual(t *testing.T) {
	reconciler := &Neo4jEnterpriseClusterReconciler{}

	t.Run("identical sets should be equal", func(t *testing.T) {
		envs := []corev1.EnvVar{
			{Name: "NEO4J_AUTH", Value: "neo4j/admin"},
			{Name: "NEO4J_EDITION", Value: "enterprise"},
		}
		assert.True(t, reconciler.envVarsEqual(envs, envs))
	})

	t.Run("current has extra env vars added by plugin controller — should still be equal", func(t *testing.T) {
		// This is the core scenario: plugin controller added NEO4J_PLUGINS and
		// NEO4J_APOC_* env vars; desired template does not contain them.
		// envVarsEqual must return true so the cluster controller does NOT overwrite.
		desired := []corev1.EnvVar{
			{Name: "NEO4J_AUTH", Value: "neo4j/admin"},
			{Name: "NEO4J_EDITION", Value: "enterprise"},
		}
		current := []corev1.EnvVar{
			{Name: "NEO4J_AUTH", Value: "neo4j/admin"},
			{Name: "NEO4J_EDITION", Value: "enterprise"},
			{Name: "NEO4J_PLUGINS", Value: `["apoc","fleet-management"]`},
			{Name: "NEO4J_APOC_EXPORT_FILE_ENABLED", Value: "true"},
		}
		assert.True(t, reconciler.envVarsEqual(current, desired),
			"extra plugin env vars in current must not trigger a 'not equal' result")
	})

	t.Run("desired has an env var absent from current — should not be equal", func(t *testing.T) {
		desired := []corev1.EnvVar{
			{Name: "NEO4J_AUTH", Value: "neo4j/admin"},
			{Name: "NEO4J_EDITION", Value: "enterprise"},
			{Name: "NEO4J_NEW_SETTING", Value: "value"},
		}
		current := []corev1.EnvVar{
			{Name: "NEO4J_AUTH", Value: "neo4j/admin"},
			{Name: "NEO4J_EDITION", Value: "enterprise"},
		}
		assert.False(t, reconciler.envVarsEqual(current, desired),
			"a desired env var missing from current must be detected")
	})

	t.Run("desired env var present with wrong value — should not be equal", func(t *testing.T) {
		desired := []corev1.EnvVar{
			{Name: "NEO4J_AUTH", Value: "neo4j/newpassword"},
		}
		current := []corev1.EnvVar{
			{Name: "NEO4J_AUTH", Value: "neo4j/oldpassword"},
		}
		assert.False(t, reconciler.envVarsEqual(current, desired),
			"value mismatch for a desired env var must be detected")
	})

	t.Run("desired env var with ValueFrom — matched correctly", func(t *testing.T) {
		secretRef := &corev1.EnvVarSource{
			SecretKeyRef: &corev1.SecretKeySelector{
				LocalObjectReference: corev1.LocalObjectReference{Name: "my-secret"},
				Key:                  "password",
			},
		}
		desired := []corev1.EnvVar{
			{Name: "DB_PASSWORD", ValueFrom: secretRef},
		}
		current := []corev1.EnvVar{
			{Name: "DB_PASSWORD", ValueFrom: secretRef},
			{Name: "NEO4J_PLUGINS", Value: `["apoc"]`}, // extra — from plugin controller
		}
		assert.True(t, reconciler.envVarsEqual(current, desired),
			"matching ValueFrom with extra env vars in current should be equal")
	})

	t.Run("desired env var with ValueFrom — different secret key", func(t *testing.T) {
		desired := []corev1.EnvVar{
			{
				Name: "DB_PASSWORD",
				ValueFrom: &corev1.EnvVarSource{
					SecretKeyRef: &corev1.SecretKeySelector{
						LocalObjectReference: corev1.LocalObjectReference{Name: "new-secret"},
						Key:                  "password",
					},
				},
			},
		}
		current := []corev1.EnvVar{
			{
				Name: "DB_PASSWORD",
				ValueFrom: &corev1.EnvVarSource{
					SecretKeyRef: &corev1.SecretKeySelector{
						LocalObjectReference: corev1.LocalObjectReference{Name: "old-secret"},
						Key:                  "password",
					},
				},
			},
		}
		assert.False(t, reconciler.envVarsEqual(current, desired),
			"different ValueFrom sources must be detected")
	})

	t.Run("empty desired — always equal regardless of current", func(t *testing.T) {
		current := []corev1.EnvVar{
			{Name: "NEO4J_PLUGINS", Value: `["apoc"]`},
		}
		assert.True(t, reconciler.envVarsEqual(current, nil),
			"empty desired set is trivially satisfied by any current set")
	})
}

// TestIsTemplateChangeSignificant_PluginAddedEnvVars ensures the full template comparison
// pipeline correctly tolerates env vars added by the plugin controller.
func TestIsTemplateChangeSignificant_PluginAddedEnvVars(t *testing.T) {
	ctrl.SetLogger(zap.New(zap.UseDevMode(true)))
	ctx := context.Background()
	reconciler := &Neo4jEnterpriseClusterReconciler{Scheme: runtime.NewScheme()}

	// desired template — what the cluster controller builds from the CRD spec
	desired := corev1.PodTemplateSpec{
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{
				{
					Name:  "neo4j",
					Image: "neo4j:5.26.0-enterprise",
					Env: []corev1.EnvVar{
						{Name: "NEO4J_EDITION", Value: "enterprise"},
						{Name: "NEO4J_ACCEPT_LICENSE_AGREEMENT", Value: "yes"},
					},
				},
			},
		},
	}

	// current template — same as desired PLUS plugin controller additions
	current := desired.DeepCopy()
	current.Spec.Containers[0].Env = append(current.Spec.Containers[0].Env,
		corev1.EnvVar{Name: "NEO4J_PLUGINS", Value: `["apoc","fleet-management"]`},
		corev1.EnvVar{Name: "NEO4J_APOC_EXPORT_FILE_ENABLED", Value: "true"},
	)

	stableCluster := &appsv1.StatefulSet{
		Spec:   appsv1.StatefulSetSpec{Replicas: int32Ptr(3)},
		Status: appsv1.StatefulSetStatus{ReadyReplicas: 3},
	}

	significant := reconciler.isTemplateChangeSignificant(ctx, *current, desired, stableCluster)
	assert.False(t, significant,
		"plugin-added env vars in current must not cause the cluster controller to overwrite the StatefulSet")
}

// Helper function
func int32Ptr(i int32) *int32 {
	return &i
}
