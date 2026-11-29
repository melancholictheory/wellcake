/*
Copyright 2026 The Wellcake Authors.
*/

package controller

import (
	"context"
	"fmt"
	"strings"

	appsv1 "k8s.io/api/apps/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	cachev1beta1 "github.com/melancholictheory/wellcake/api/v1beta1"
)

// patchClusterStatus applies mutate to vc.Status and sends a MergeFrom status
// patch. Capturing the base copy before mutate ensures only changed fields are
// included in the patch payload.
func (r *ValkeyClusterReconciler) patchClusterStatus(
	ctx context.Context, vc *cachev1beta1.ValkeyCluster, mutate func(*cachev1beta1.ValkeyClusterStatus),
) error {
	patch := client.MergeFrom(vc.DeepCopy())
	mutate(&vc.Status)
	return r.Status().Patch(ctx, vc, patch)
}

// setAvailableAndReadyConditions updates both the human-readable Available
// condition and the kstatus-compatible Ready condition together so every
// topology exposes a consistent readiness signal.
func setAvailableAndReadyConditions(vc *cachev1beta1.ValkeyCluster, ready bool, reason, msg string) {
	now := metav1.Now()
	setCondition(&vc.Status.Conditions, metav1.Condition{
		Type:               cachev1beta1.ConditionAvailable,
		Status:             condStatus(ready),
		Reason:             reason,
		Message:            msg,
		ObservedGeneration: vc.Generation,
		LastTransitionTime: now,
	})
	setReadyCondition(&vc.Status, ready, reason, msg)
}

// setReadyCondition mirrors the kstatus-style Ready condition off whatever
// drives Available, so generic tooling (Crossplane auto-ready, kubectl wait,
// kstatus) sees a real readiness signal that flips only on actual transitions.
func setReadyCondition(st *cachev1beta1.ValkeyClusterStatus, ready bool, reason, msg string) {
	setCondition(&st.Conditions, metav1.Condition{
		Type:               cachev1beta1.ConditionReady,
		Status:             condStatus(ready),
		Reason:             reason,
		Message:            msg,
		ObservedGeneration: st.ObservedGeneration,
		LastTransitionTime: metav1.Now(),
	})
}

// updateStatus updates status for the Standalone / Replication topologies. The
// observedPrimary argument is the pod that the operator believes is currently
// primary after surveyReplication / reconcileFailover; an empty string falls
// back to pod-0 once at least one pod is ready.
func (r *ValkeyClusterReconciler) updateStatus(
	ctx context.Context, vc *cachev1beta1.ValkeyCluster, sts *appsv1.StatefulSet, observedPrimary string,
) error {
	phase := cachev1beta1.PhaseCreating
	if sts.Status.ReadyReplicas == *sts.Spec.Replicas && sts.Status.ReadyReplicas > 0 {
		phase = cachev1beta1.PhaseReady
	} else if sts.Status.ReadyReplicas > 0 {
		phase = cachev1beta1.PhaseUpdating
	}

	primary := observedPrimary
	if primary == "" && sts.Status.ReadyReplicas > 0 {
		primary = fmt.Sprintf("%s-0", sts.Name)
	}

	msg := fmt.Sprintf("%d/%d ready, primary=%s", sts.Status.ReadyReplicas, *sts.Spec.Replicas, primary)
	return r.patchClusterStatus(ctx, vc, func(st *cachev1beta1.ValkeyClusterStatus) {
		st.Phase = phase
		st.ReadyReplicas = sts.Status.ReadyReplicas
		st.Primary = primary
		st.InternalEndpoint = internalEndpoint(vc)
		st.ObservedGeneration = vc.Generation
		setAvailableAndReadyConditions(vc, phase == cachev1beta1.PhaseReady, string(phase), msg)
	})
}

// updateSentinelStatus updates status for the Sentinel topology, including the
// kstatus Ready condition and InternalEndpoint for parity with the other
// topologies.
func (r *ValkeyClusterReconciler) updateSentinelStatus(
	ctx context.Context,
	vc *cachev1beta1.ValkeyCluster,
	sts, sentinelSTS *appsv1.StatefulSet,
	phase cachev1beta1.ValkeyClusterPhase,
	msg string,
) error {
	ready := phase == cachev1beta1.PhaseReady
	return r.patchClusterStatus(ctx, vc, func(st *cachev1beta1.ValkeyClusterStatus) {
		st.Phase = phase
		st.ReadyReplicas = sts.Status.ReadyReplicas
		st.InternalEndpoint = internalEndpoint(vc)
		st.ObservedGeneration = vc.Generation
		if msg == "" && sentinelSTS != nil {
			msg = fmt.Sprintf("valkey %d/%d, sentinel %d/%d",
				sts.Status.ReadyReplicas, *sts.Spec.Replicas,
				sentinelSTS.Status.ReadyReplicas, *sentinelSTS.Spec.Replicas)
		}
		setAvailableAndReadyConditions(vc, ready, string(phase), msg)
	})
}

// updateClusterStatus updates status for the Cluster topology.
func (r *ValkeyClusterReconciler) updateClusterStatus(
	ctx context.Context,
	vc *cachev1beta1.ValkeyCluster,
	readyReplicas int32,
	allReady bool,
	shardDetails []cachev1beta1.ShardStatus,
) error {
	want := totalReplicas(vc)
	readyShards, degraded := summarizeShards(shardDetails)
	recordShards(vc.Namespace, vc.Name, shardDetails)

	var phase cachev1beta1.ValkeyClusterPhase
	var availReason, availMsg string
	switch {
	case !allReady:
		phase = cachev1beta1.PhaseCreating
		availReason = "PodsNotReady"
		availMsg = fmt.Sprintf("%d/%d pods ready", readyReplicas, want)
	case !vc.Status.ClusterInitialized:
		phase = cachev1beta1.PhaseCreating
		availReason = "Bootstrapping"
		availMsg = "Running valkey-cli --cluster create"
	default:
		phase = cachev1beta1.PhaseReady
		availReason = reasonReady
		availMsg = fmt.Sprintf("Cluster of %d shards is ready (%d healthy)", *vc.Spec.Shards, readyShards)
	}

	return r.patchClusterStatus(ctx, vc, func(st *cachev1beta1.ValkeyClusterStatus) {
		st.Shards = *vc.Spec.Shards
		st.ReadyReplicas = readyReplicas
		st.InternalEndpoint = internalEndpoint(vc)
		st.ObservedGeneration = vc.Generation
		st.ShardDetails = shardDetails
		st.ReadyShards = readyShards
		st.Phase = phase
		setAvailableAndReadyConditions(vc, phase == cachev1beta1.PhaseReady, availReason, availMsg)

		// ShardsHealthy: True iff every observed shard is Ready. Degraded or
		// Down -> False with a reason that names the impacted shard indices.
		if len(shardDetails) > 0 {
			shardCond := metav1.Condition{
				Type:               cachev1beta1.ConditionShardsHealthy,
				ObservedGeneration: vc.Generation,
				LastTransitionTime: metav1.Now(),
			}
			if len(degraded) == 0 {
				shardCond.Status = metav1.ConditionTrue
				shardCond.Reason = "AllHealthy"
				shardCond.Message = fmt.Sprintf("%d shards healthy", readyShards)
			} else {
				shardCond.Status = metav1.ConditionFalse
				shardCond.Reason = "ShardsNotHealthy"
				shardCond.Message = fmt.Sprintf("unhealthy shards: %s", strings.Join(degraded, ", "))
			}
			setCondition(&st.Conditions, shardCond)
		}
	})
}

// setPhase marks the cluster Failed with the given reason/message.
func (r *ValkeyClusterReconciler) setPhase(ctx context.Context, vc *cachev1beta1.ValkeyCluster, reason, msg string) error {
	return r.patchClusterStatus(ctx, vc, func(st *cachev1beta1.ValkeyClusterStatus) {
		st.Phase = cachev1beta1.PhaseFailed
		st.ObservedGeneration = vc.Generation
		setAvailableAndReadyConditions(vc, false, reason, msg)
	})
}
