/*
Copyright 2026 The Wellcake Authors.
*/

package controller

import (
	"context"
	"strings"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	cachev1beta1 "github.com/melancholictheory/wellcake/api/v1beta1"
)

func TestClusterJobsUseExistingAuthSecret(t *testing.T) {
	vc := &cachev1beta1.ValkeyCluster{
		ObjectMeta: metav1.ObjectMeta{Name: "cl", Namespace: "ns"},
		Spec: cachev1beta1.ValkeyClusterSpec{
			Topology:         cachev1beta1.TopologyCluster,
			Shards:           ptr.To[int32](3),
			ReplicasPerShard: ptr.To[int32](1),
			Image:            "valkey/valkey:8.0",
			Auth:             &cachev1beta1.AuthSpec{Enabled: new(true), ExistingSecret: "custom-auth"},
			RestoreFrom: &cachev1beta1.RestoreSpec{
				SourceKey: "backups/cl-shard-{shard}.rdb",
				S3:        &cachev1beta1.S3Spec{Bucket: "b", Region: "r", CredentialsSecret: "s3-creds"},
			},
		},
		Status: cachev1beta1.ValkeyClusterStatus{LastAppliedReplicas: 4},
	}

	jobs := map[string]*batchv1.Job{
		"bootstrap":       buildBootstrapJob(vc, "secret", "cl-bootstrap"),
		"scaleup":         buildScaleUpJob(vc, "secret", "cl-scaleup"),
		"scaledown":       buildScaleDownJob(vc, "secret", "cl-scaledown"),
		"reshard":         buildReshardJob(vc, "secret", "cl-reshard"),
		"restoreAssembly": buildRestoreAssemblyJob(vc, "secret", "cl-restore-assembly"),
	}

	for name, job := range jobs {
		t.Run(name, func(t *testing.T) {
			var found string
			for _, e := range job.Spec.Template.Spec.Containers[0].Env {
				if e.Name == envValkeyPassword && e.ValueFrom != nil && e.ValueFrom.SecretKeyRef != nil {
					found = e.ValueFrom.SecretKeyRef.Name
				}
			}
			if found != "custom-auth" {
				t.Errorf("%s job password secret = %q, want %q", name, found, "custom-auth")
			}
		})
	}
}

func TestBuildReshardJobPerShardTargetHost(t *testing.T) {
	vc := perShardCR()
	job := buildReshardJob(vc, "pw", "kv-reshard")
	script := job.Spec.Template.Spec.Containers[0].Command[2]
	if !strings.Contains(script, "kv-sh0-0.kv-sh0.ns.svc.cluster.local") {
		t.Errorf("per-shard reshard script should target shard-0 pod-0:\n%s", script)
	}
	if strings.Contains(script, "kv-0.kv-headless") {
		t.Errorf("per-shard reshard script must not target single-STS host:\n%s", script)
	}
}

func TestACLTargetsPerShardWorkload(t *testing.T) {
	vc := perShardCR() // 3 shards, 1 replica per shard -> 6 pods
	r := &ValkeyACLReconciler{}
	got := r.aclTargets(vc, valkeyPort)
	if len(got) != 6 {
		t.Fatalf("aclTargets len = %d, want 6 (%v)", len(got), got)
	}
	if got[0] != "kv-sh0-0.kv-sh0.ns.svc.cluster.local" || got[5] != "kv-sh2-1.kv-sh2.ns.svc.cluster.local" {
		t.Errorf("unexpected per-shard aclTargets: %v", got)
	}
}

func TestReconcileHibernateScalesAllManagedStatefulSets(t *testing.T) {
	t.Run("per-shard cluster", func(t *testing.T) {
		scheme := newTestScheme(t)
		vc := perShardCR()
		vc.Annotations = map[string]string{hibernateAnnotation: valueTrue}

		sts0 := &appsv1.StatefulSet{ObjectMeta: metav1.ObjectMeta{Name: "kv-sh0", Namespace: "ns"}, Spec: appsv1.StatefulSetSpec{Replicas: ptr.To[int32](2)}}
		sts1 := &appsv1.StatefulSet{ObjectMeta: metav1.ObjectMeta{Name: "kv-sh1", Namespace: "ns"}, Spec: appsv1.StatefulSetSpec{Replicas: ptr.To[int32](2)}}
		sts2 := &appsv1.StatefulSet{ObjectMeta: metav1.ObjectMeta{Name: "kv-sh2", Namespace: "ns"}, Spec: appsv1.StatefulSetSpec{Replicas: ptr.To[int32](2)}}

		c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(vc, sts0, sts1, sts2).
			WithStatusSubresource(&cachev1beta1.ValkeyCluster{}).Build()
		r := &ValkeyClusterReconciler{Client: c, Scheme: scheme}
		reconcileUntilStable(t, r, types.NamespacedName{Name: vc.Name, Namespace: vc.Namespace})

		for _, name := range []string{"kv-sh0", "kv-sh1", "kv-sh2"} {
			var got appsv1.StatefulSet
			if err := c.Get(context.Background(), types.NamespacedName{Name: name, Namespace: "ns"}, &got); err != nil {
				t.Fatalf("get %s: %v", name, err)
			}
			if got.Spec.Replicas == nil || *got.Spec.Replicas != 0 {
				t.Errorf("%s replicas = %v, want 0", name, got.Spec.Replicas)
			}
		}
	})

	t.Run("sentinel topology", func(t *testing.T) {
		scheme := newTestScheme(t)
		vc := sentinelCR()
		vc.Annotations = map[string]string{hibernateAnnotation: valueTrue}

		dataSTS := &appsv1.StatefulSet{ObjectMeta: metav1.ObjectMeta{Name: vc.Name, Namespace: vc.Namespace}, Spec: appsv1.StatefulSetSpec{Replicas: ptr.To[int32](3)}}
		senSTS := &appsv1.StatefulSet{ObjectMeta: metav1.ObjectMeta{Name: vc.Name + "-sentinel", Namespace: vc.Namespace}, Spec: appsv1.StatefulSetSpec{Replicas: ptr.To[int32](3)}}

		c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(vc, dataSTS, senSTS).
			WithStatusSubresource(&cachev1beta1.ValkeyCluster{}).Build()
		r := &ValkeyClusterReconciler{Client: c, Scheme: scheme}
		reconcileUntilStable(t, r, types.NamespacedName{Name: vc.Name, Namespace: vc.Namespace})

		for _, name := range []string{vc.Name, vc.Name + "-sentinel"} {
			var got appsv1.StatefulSet
			if err := c.Get(context.Background(), types.NamespacedName{Name: name, Namespace: vc.Namespace}, &got); err != nil {
				t.Fatalf("get %s: %v", name, err)
			}
			if got.Spec.Replicas == nil || *got.Spec.Replicas != 0 {
				t.Errorf("%s replicas = %v, want 0", name, got.Spec.Replicas)
			}
		}
	})
}

func TestReconcileSentinelSetsReadyConditionAndEndpoint(t *testing.T) {
	scheme := newTestScheme(t)
	vc := sentinelCR()
	vc.Spec.Replicas = 3
	dataSTS := &appsv1.StatefulSet{
		ObjectMeta: metav1.ObjectMeta{Name: vc.Name, Namespace: vc.Namespace},
		Spec:       appsv1.StatefulSetSpec{Replicas: ptr.To[int32](3)},
		Status:     appsv1.StatefulSetStatus{ReadyReplicas: 3},
	}
	senSTS := &appsv1.StatefulSet{
		ObjectMeta: metav1.ObjectMeta{Name: vc.Name + "-sentinel", Namespace: vc.Namespace},
		Spec:       appsv1.StatefulSetSpec{Replicas: ptr.To[int32](3)},
		Status:     appsv1.StatefulSetStatus{ReadyReplicas: 3},
	}
	// Provide password secret so ensurePasswordSecret succeeds cleanly.
	pwSec := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: vc.Name + "-auth", Namespace: vc.Namespace},
		Data:       map[string][]byte{secretKeyPassword: []byte("pw")},
	}
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(vc, dataSTS, senSTS, pwSec).
		WithStatusSubresource(&cachev1beta1.ValkeyCluster{}).Build()
	r := &ValkeyClusterReconciler{Client: c, Scheme: scheme}
	key := types.NamespacedName{Name: vc.Name, Namespace: vc.Namespace}

	reconcileUntilStable(t, r, key)

	var got cachev1beta1.ValkeyCluster
	if err := c.Get(context.Background(), key, &got); err != nil {
		t.Fatal(err)
	}
	if got.Status.InternalEndpoint != vc.Name+"."+vc.Namespace+".svc:6379" {
		t.Errorf("InternalEndpoint = %q, want %s.%s.svc:6379", got.Status.InternalEndpoint, vc.Name, vc.Namespace)
	}
	readyCond := meta.FindStatusCondition(got.Status.Conditions, cachev1beta1.ConditionReady)
	if readyCond == nil || readyCond.Status != metav1.ConditionTrue {
		t.Errorf("Ready condition = %+v, want True", readyCond)
	}
}
