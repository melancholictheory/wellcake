/*
Copyright 2026 The Wellcake Authors.
*/

package controller

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"maps"
	"sort"
	"strings"

	cachev1beta1 "github.com/melancholictheory/wellcake/api/v1beta1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

const (
	valkeyPort     int32 = 6379
	valkeyTLSPort  int32 = 6380
	clusterBusPort int32 = 16379
	exporterPort   int32 = 9121
	// tlsAutoReloadIntervalSec is the Valkey 9.1+ background TLS-reload cadence
	// (fallback to the operator's watch-driven reload — see renderValkeyConf).
	tlsAutoReloadIntervalSec = 3600
	configVolumeName         = "config"
	dataVolumeName           = "data"
	tlsVolumeName            = "tls"
	// sourceCAVolumeName/Path carry the source cluster's CA bundle (S4) into the
	// config-init container so it can be merged with the local CA into the
	// combined trust bundle on the data PVC.
	sourceCAVolumeName   = "source-ca"
	sourceCAMountPath    = "/etc/valkey/source-ca"
	configHashAnnotation = cachev1beta1.AnnotationConfigHash
	// Operator-honored request annotations on the ValkeyCluster CR. Each carries
	// an opaque token (the plugin writes a timestamp); the reconciler acts once
	// per distinct token and records the handled token in status.
	restartAnnotation        = cachev1beta1.AnnotationRestart
	restartedAtPodAnnotation = cachev1beta1.AnnotationRestartedAt
	reshardAnnotation        = cachev1beta1.AnnotationReshard
	failoverAnnotation       = cachev1beta1.AnnotationFailover
	failoverTargetAnnotation = cachev1beta1.AnnotationFailoverTarget
	rotatePasswordAnnotation = cachev1beta1.AnnotationRotatePassword
	hibernateAnnotation      = cachev1beta1.AnnotationHibernate // "true" → scale to 0, keep PVCs
	// rolloutHoldAnnotation ("true") keeps the proactive rollout from deleting
	// any further pod: the StatefulSets get the new template, but the pods stay
	// on their current revision until the annotation is removed. It lets an
	// operator upgrade that changes the render roll the clusters one at a time.
	rolloutHoldAnnotation = cachev1beta1.AnnotationRolloutHold
	// proactiveRolloutAnnotation opts a single cluster into ADR 0004 proactive
	// rolling restart ("true" → OnDelete + operator-driven rollout). Per-cluster
	// (no global flag / CRD change) and consistent with the other opt-in
	// annotations above; lets it ride out behind a CR toggle while it soaks.
	proactiveRolloutAnnotation = cachev1beta1.AnnotationProactiveRollout
	configMountPath            = "/etc/valkey"
	dataMountPath              = "/data"
	tlsMountPath               = "/etc/valkey/tls"
	defaultDataSize            = "10Gi"
	defaultCacheDataSize       = "1Gi"
	componentLabel             = "app.kubernetes.io/component"
	nameLabel                  = "app.kubernetes.io/name"
	instanceLabel              = "app.kubernetes.io/instance"
	partOfLabel                = "app.kubernetes.io/part-of"
	managedByLabel             = "app.kubernetes.io/managed-by"
	// roleLabel marks a data pod's current replication role so a Service can
	// select just the primary (or just the replicas). The operator stamps it on
	// every reconcile and moves it on failover; it is NOT part of any workload
	// selector, so re-stamping is a plain label patch.
	roleLabel = cachev1beta1.LabelRole

	// Shared literals used across job/pod/script builders.
	shellCmd            = "/bin/sh"
	metricsPortName     = "metrics"
	gossipPortName      = "gossip"
	backupVolumeName    = "backup"
	envValkeyPassword   = "VALKEY_PASSWORD"
	envAWSAccessKey     = "AWS_ACCESS_KEY_ID"
	envAWSSecretKey     = "AWS_SECRET_ACCESS_KEY"
	envAWSDefaultRegion = "AWS_DEFAULT_REGION"
	envS3EndpointURL    = "ENDPOINT_URL"
	workVolumeName      = "work"
	defaultAWSCLIImage  = "amazon/aws-cli:2.15.0"
	// s3EndpointURLFlag is appended to aws-cli calls when a custom S3 endpoint
	// is set; the value is read at runtime from the ENDPOINT_URL env var.
	s3EndpointURLFlag = ` --endpoint-url "$ENDPOINT_URL"`
	// noAuthWarningArgs is appended to in-container valkey-cli invocations when
	// auth is enabled, reading the password from the VALKEY_PASSWORD env var.
	noAuthWarningArgs = ` -a "$VALKEY_PASSWORD" --no-auth-warning`

	// Persistence modes (spec.storage.mode / profile-derived).
	storageModeAOF  = "aof"
	storageModeBoth = "both"
	storageModeNone = "none"

	// defaultSaveSchedule is the RDB snapshot schedule of the rdb and both
	// modes, unless spec.config sets save.
	defaultSaveSchedule = "3600 1 300 100 60 10000"

	// Shared identifiers / well-known values.
	secretKeyPassword = "password"
	appValkey         = "valkey"
	operatorName      = "valkey-operator" // part-of / managed-by label value
	valkeyConfFile    = "valkey.conf"
	componentSentinel = "sentinel"
	reasonReady       = "Ready"
	valueTrue         = "true"
	// Replication roles as reported by INFO replication / CLUSTER NODES.
	roleMaster = "master"
	roleSlave  = "slave"
	// roleLabel values stamped on data pods (client-facing terminology).
	rolePrimary = "primary"
	roleReplica = "replica"
	// topologyKeyHostname is the node-level failure domain for pod (anti-)affinity.
	topologyKeyHostname = "kubernetes.io/hostname"
	// Prometheus metric label names reused across collectors.
	labelNamespace = "namespace"
	labelCluster   = "cluster"
	labelResult    = "result"
)

// usesPersistence is deliberately always true: emptyDir is unsafe because
// ephemeral-storage pressure can trigger pod eviction (kubelet evicts on
// nodefs.available). For Valkey that would mean an availability hit on an
// in-memory service. We always provision a PVC; for Cache profile it's small
// (1Gi by default) and persistence directives are disabled in valkey.conf so
// nothing is written to it.

func labelsFor(vc *cachev1beta1.ValkeyCluster) map[string]string {
	return map[string]string{
		nameLabel:      appValkey,
		instanceLabel:  vc.Name,
		partOfLabel:    operatorName,
		managedByLabel: operatorName,
		componentLabel: strings.ToLower(string(vc.Spec.Topology)),
	}
}

// podLabelsFor returns the labels of a pod template: spec.podLabels, with the
// operator's own labels on top. The CRD rejects podLabels keys under the
// operator's prefixes, so the merge order is only a safety net. Left unset, the
// labels are unchanged.
func podLabelsFor(vc *cachev1beta1.ValkeyCluster, labels map[string]string) map[string]string {
	if len(vc.Spec.PodLabels) == 0 {
		return labels
	}
	out := maps.Clone(vc.Spec.PodLabels)
	maps.Copy(out, labels)
	return out
}

func headlessServiceName(vc *cachev1beta1.ValkeyCluster) string {
	return fmt.Sprintf("%s-headless", vc.Name)
}

func clientServiceName(vc *cachev1beta1.ValkeyCluster) string { return vc.Name }

// valkeyClientPort returns the data-plane port Valkey serves on (6380 with TLS,
// 6379 without).
func valkeyClientPort(vc *cachev1beta1.ValkeyCluster) int32 {
	if tlsEnabled(vc) {
		return valkeyTLSPort
	}
	return valkeyPort
}

// valkeyCLITLSArgs returns the valkey-cli TLS flags used by operator Jobs and
// CronJobs (empty when TLS is disabled).
func valkeyCLITLSArgs(vc *cachev1beta1.ValkeyCluster) string {
	if !tlsEnabled(vc) {
		return ""
	}
	return fmt.Sprintf(" --tls --cert %s/tls.crt --key %s/tls.key --cacert %s/ca.crt --insecure",
		tlsMountPath, tlsMountPath, tlsMountPath)
}

// valkeyCLIAuthArgs returns the valkey-cli auth flags when a password is active.
func valkeyCLIAuthArgs(authActive bool) string {
	if !authActive {
		return ""
	}
	return noAuthWarningArgs
}

// managedStatefulSetNames returns the names of all StatefulSets owned by vc,
// covering single-STS, per-shard Cluster (ADR 0005), and Sentinel topologies.
func managedStatefulSetNames(vc *cachev1beta1.ValkeyCluster) []string {
	if perShardEnabled(vc) {
		n := shardCountOf(vc)
		names := make([]string, 0, n)
		for s := range n {
			names = append(names, shardStsName(vc, s))
		}
		return names
	}
	names := []string{statefulSetName(vc)}
	if vc.Spec.Topology == cachev1beta1.TopologySentinel {
		names = append(names, sentinelStatefulSetName(vc))
	}
	return names
}

// internalEndpoint is the in-cluster client endpoint (host:port) of the client
// Service, surfaced in status for consumers (and wrappers like Crossplane).
func internalEndpoint(vc *cachev1beta1.ValkeyCluster) string {
	return fmt.Sprintf("%s.%s.svc:%d", clientServiceName(vc), vc.Namespace, valkeyClientPort(vc))
}

func statefulSetName(vc *cachev1beta1.ValkeyCluster) string { return vc.Name }

func configMapName(vc *cachev1beta1.ValkeyCluster) string {
	return vc.Name + "-config-v2"
}

func passwordSecretName(vc *cachev1beta1.ValkeyCluster) string {
	return fmt.Sprintf("%s-auth", vc.Name)
}

func authSecretName(vc *cachev1beta1.ValkeyCluster) string {
	if vc.Spec.Auth != nil && vc.Spec.Auth.ExistingSecret != "" {
		return vc.Spec.Auth.ExistingSecret
	}
	return passwordSecretName(vc)
}

// hibernated reports whether the cluster is requested to be hibernated
// (scaled to zero while keeping PVCs) via the hibernate annotation.
func hibernated(vc *cachev1beta1.ValkeyCluster) bool {
	return vc.Annotations[hibernateAnnotation] == valueTrue
}

func tlsSecretName(vc *cachev1beta1.ValkeyCluster) string {
	if vc.Spec.TLS != nil && vc.Spec.TLS.ExistingSecret != "" {
		return vc.Spec.TLS.ExistingSecret
	}
	return fmt.Sprintf("%s-tls", vc.Name)
}

// configHashFromData returns a deterministic short hash of a ConfigMap.Data map,
// used to roll the StatefulSet pods whenever valkey.conf or entrypoint.sh changes.
func configHashFromData(data map[string]string) string {
	keys := make([]string, 0, len(data))
	for k := range data {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	h := sha256.New()
	for _, k := range keys {
		h.Write([]byte(k))
		h.Write([]byte{0})
		h.Write([]byte(data[k]))
		h.Write([]byte{0})
	}
	return hex.EncodeToString(h.Sum(nil))[:16]
}

// appliedHashAnnotation stamps a resource with the hash of the operator-owned
// fields it was last reconciled to, so the next reconcile can skip a no-op
// Update.
const appliedHashAnnotation = cachev1beta1.AnnotationAppliedHash

// appliedSpecHash is a deterministic hash of the operator-owned fields of a
// resource. It backs the diff gate for the pod-template-bearing resources
// (StatefulSet, backup CronJob) whose specs carry BOTH server-defaulted fields
// AND operator-owned lists that can shrink. Unlike DeepDerivative it detects a
// REMOVED element (a dropped sidecar container, volume, or port — DeepDerivative
// treats a shorter desired list as an already-satisfied prefix); unlike DeepEqual
// it ignores API-server defaults, because it hashes the DESIRED value and never
// the live object. json.Marshal sorts map keys, so the output is stable.
func appliedSpecHash(v any) string {
	b, err := json.Marshal(v)
	if err != nil {
		return "" // unhashable → never matches → always Update (safe fallback)
	}
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

func generatePassword() (string, error) {
	const n = 32
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	return base64.RawURLEncoding.EncodeToString(b)[:n], nil
}

func valkeyConfigArg(value string) string {
	var b strings.Builder
	b.WriteByte('"')
	for i := range len(value) {
		switch c := value[i]; c {
		case '\\', '"':
			b.WriteByte('\\')
			b.WriteByte(c)
		case '\a':
			b.WriteString(`\a`)
		case '\b':
			b.WriteString(`\b`)
		case '\n':
			b.WriteString(`\n`)
		case '\r':
			b.WriteString(`\r`)
		case '\t':
			b.WriteString(`\t`)
		default:
			if c < 0x20 || c == 0x7f {
				fmt.Fprintf(&b, `\x%02x`, c)
				continue
			}
			b.WriteByte(c)
		}
	}
	b.WriteByte('"')
	return b.String()
}

func tlsEnabled(vc *cachev1beta1.ValkeyCluster) bool {
	return vc.Spec.TLS != nil && vc.Spec.TLS.Enabled
}

// topologyReplicates reports whether the topology has replicas that connect to a
// primary (so a dedicated replication user is worth seeding). Standalone is the
// only topology with no replication link.
func topologyReplicates(vc *cachev1beta1.ValkeyCluster) bool {
	return vc.Spec.Topology != cachev1beta1.TopologyStandalone
}

// isReservedACLUser reports whether an ACL user is operator-managed (the default
// user plus the dedicated Sentinel, replication and exporter identities) and so must never
// be dropped by the ValkeyACL reconciler. The webhook rejects the same names.
func isReservedACLUser(name string) bool {
	return name == "default" || name == sentinelACLUser || name == replicationACLUser || name == exporterACLUser
}

// managedACLUser is an operator-seeded non-default ACL user plus the ACL rules
// (channels + commands) that define it.
type managedACLUser struct {
	name  string
	rules string
}

// managedNonDefaultUsers returns the operator-managed ACL users (besides default)
// this topology seeds, so password rotation can re-key them along with default.
// Their password always matches the cluster auth password; leaving them stale
// after a rotation would break the replica links (masteruser) and Sentinel.
func managedNonDefaultUsers(vc *cachev1beta1.ValkeyCluster) []managedACLUser {
	var users []managedACLUser
	if topologyReplicates(vc) {
		users = append(users, managedACLUser{replicationACLUser, replicationACLCommands})
	}
	if vc.Spec.Topology == cachev1beta1.TopologySentinel {
		users = append(users, managedACLUser{sentinelACLUser, "&* " + sentinelACLCommands})
	}
	return users
}

func renderReplicationAuth(config *strings.Builder, vc *cachev1beta1.ValkeyCluster) {
	if vc.Spec.AuthEnabled() && topologyReplicates(vc) {
		fmt.Fprintf(config, "masteruser %s\n", replicationACLUser)
	}
}

// sourceCAMergeEnabled reports whether this cluster pulls from an external TLS
// primary signed by a separate CA (S4). When true the operator merges that CA
// with the local cluster CA into one trust bundle, because Valkey reads a single
// global tls-ca-cert-file for both internal replication and the outbound link to
// the source. Requires local TLS (the pods need their own cert/key to speak
// tls-replication) — enforced by CEL and the webhook, re-checked here.
func sourceCAMergeEnabled(vc *cachev1beta1.ValkeyCluster) bool {
	r := vc.Spec.ReplicateFrom
	return r != nil && r.TLS && r.CASecret != nil && tlsEnabled(vc)
}

// caCertPath is the path Valkey's tls-ca-cert-file points at. Normally it's the
// cluster's own ca.crt from the TLS Secret; under S4 source-CA merge it's the
// combined bundle on the data PVC (local CA + source CA), built at pod init.
// Both renderValkeyConf and the live TLS reload (CONFIG SET tls-ca-cert-file)
// must agree on this, or a local cert renewal would reset trust off the bundle
// and silently break the source replication link.
func caCertPath(vc *cachev1beta1.ValkeyCluster) string {
	if sourceCAMergeEnabled(vc) {
		return dataMountPath + "/ca-bundle.crt"
	}
	return tlsMountPath + "/" + secretKeyTLSCACert
}

func metricsEnabled(vc *cachev1beta1.ValkeyCluster) bool {
	return vc.Spec.Metrics != nil && vc.Spec.Metrics.Enabled
}

// sentinelMetricsEnabled reports whether the Sentinel pods get the exporter
// sidecar too (spec.metrics.sentinel, Sentinel topology only).
func sentinelMetricsEnabled(vc *cachev1beta1.ValkeyCluster) bool {
	return metricsEnabled(vc) && vc.Spec.Metrics.Sentinel && vc.Spec.Topology == cachev1beta1.TopologySentinel
}

func condStatus(ok bool) metav1.ConditionStatus {
	if ok {
		return metav1.ConditionTrue
	}
	return metav1.ConditionFalse
}

// setCondition upserts a condition with a stable readiness contract that
// Crossplane's provider-kubernetes (via kstatus) depends on:
//   - LastTransitionTime moves ONLY when Status actually flips, so a steady
//     condition does not churn its timestamp every reconcile (no flapping);
//   - Reason, Message and ObservedGeneration are always reconciled to the
//     latest values, so a spec bump that doesn't flip the condition still
//     advances the condition's observedGeneration (kstatus reads it to decide
//     whether the reported status is current).
//
// This is exactly the semantics of apimachinery's meta.SetStatusCondition;
// delegating keeps us aligned with the canonical, well-tested implementation
// instead of re-deriving the flip rules by hand.
func setCondition(conds *[]metav1.Condition, c metav1.Condition) {
	meta.SetStatusCondition(conds, c)
}
