/*
Copyright 2026 The Wellcake Authors.
*/

package v1beta1

// Annotations, labels, and finalizer shared across the controller, admission
// webhooks, and kubectl-valkey plugin.
const (
	FinalizerCleanup = "valkey.wellcake.io/cleanup"

	// Operator-honored request annotations on ValkeyCluster CRs.
	AnnotationRestart        = "valkey.wellcake.io/restart"
	AnnotationReshard        = "valkey.wellcake.io/reshard"
	AnnotationFailover       = "valkey.wellcake.io/failover"
	AnnotationFailoverTarget = "valkey.wellcake.io/failover-target"
	AnnotationRotatePassword = "valkey.wellcake.io/rotate-password"
	AnnotationHibernate      = "valkey.wellcake.io/hibernate"

	// Opt-in policy and rollout annotations on ValkeyCluster CRs.
	AnnotationProactiveRollout            = "valkey.wellcake.io/proactive-rollout"
	AnnotationRolloutHold                 = "valkey.wellcake.io/rollout-hold"
	AnnotationQuorumTakeover              = "valkey.wellcake.io/quorum-takeover"
	AnnotationAcceptReplicationDurability = "valkey.wellcake.io/accept-replication-durability-risk"

	// Operator-managed pod, StatefulSet, and PVC annotations.
	AnnotationConfigHash        = "valkey.wellcake.io/config-hash"
	AnnotationAppliedHash       = "valkey.wellcake.io/applied-hash"
	AnnotationRestartedAt       = "valkey.wellcake.io/restarted-at"
	AnnotationResizeRequestedAt = "valkey.wellcake.io/resize-requested-at"

	// Operator-managed labels on secondary resources.
	LabelRole         = "valkey.wellcake.io/role"
	LabelPlane        = "valkey.wellcake.io/plane"
	LabelManualBackup = "valkey.wellcake.io/manual-backup"
)
