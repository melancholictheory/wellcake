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
	"strconv"
	"strings"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	policyv1 "k8s.io/api/policy/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/utils/ptr"

	cachev1beta1 "github.com/melancholictheory/wellcake/api/v1beta1"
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
	configHashAnnotation = "valkey.wellcake.io/config-hash"
	// Operator-honored request annotations on the ValkeyCluster CR. Each carries
	// an opaque token (the plugin writes a timestamp); the reconciler acts once
	// per distinct token and records the handled token in status.
	restartAnnotation        = "valkey.wellcake.io/restart"
	restartedAtPodAnnotation = "valkey.wellcake.io/restarted-at"
	reshardAnnotation        = "valkey.wellcake.io/reshard"
	failoverAnnotation       = "valkey.wellcake.io/failover"
	failoverTargetAnnotation = "valkey.wellcake.io/failover-target"
	rotatePasswordAnnotation = "valkey.wellcake.io/rotate-password"
	hibernateAnnotation      = "valkey.wellcake.io/hibernate" // "true" → scale to 0, keep PVCs
	// rolloutHoldAnnotation ("true") keeps the proactive rollout from deleting
	// any further pod: the StatefulSets get the new template, but the pods stay
	// on their current revision until the annotation is removed. It lets an
	// operator upgrade that changes the render roll the clusters one at a time.
	rolloutHoldAnnotation = "valkey.wellcake.io/rollout-hold"
	// proactiveRolloutAnnotation opts a single cluster into ADR 0004 proactive
	// rolling restart ("true" → OnDelete + operator-driven rollout). Per-cluster
	// (no global flag / CRD change) and consistent with the other opt-in
	// annotations above; lets it ride out behind a CR toggle while it soaks.
	proactiveRolloutAnnotation = "valkey.wellcake.io/proactive-rollout"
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
	roleLabel = "valkey.wellcake.io/role"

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
const appliedHashAnnotation = "valkey.wellcake.io/applied-hash"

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

func buildHeadlessService(vc *cachev1beta1.ValkeyCluster) *corev1.Service {
	port := valkeyClientPort(vc)
	ports := []corev1.ServicePort{{
		Name:       appValkey,
		Port:       port,
		TargetPort: intstr.FromString(appValkey),
		Protocol:   corev1.ProtocolTCP,
	}}
	if vc.Spec.Topology == cachev1beta1.TopologyCluster {
		ports = append(ports, corev1.ServicePort{
			Name:       gossipPortName,
			Port:       clusterBusPort,
			TargetPort: intstr.FromString(gossipPortName),
			Protocol:   corev1.ProtocolTCP,
		})
	}
	return &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{
			Name:      headlessServiceName(vc),
			Namespace: vc.Namespace,
			Labels:    labelsFor(vc),
		},
		Spec: corev1.ServiceSpec{
			ClusterIP:                corev1.ClusterIPNone,
			PublishNotReadyAddresses: true,
			Selector:                 labelsFor(vc),
			Ports:                    ports,
		},
	}
}

func buildClientService(vc *cachev1beta1.ValkeyCluster) *corev1.Service {
	port := valkeyClientPort(vc)
	ports := []corev1.ServicePort{{
		Name:       appValkey,
		Port:       port,
		TargetPort: intstr.FromString(appValkey),
		Protocol:   corev1.ProtocolTCP,
	}}
	if metricsEnabled(vc) {
		ports = append(ports, corev1.ServicePort{
			Name:       metricsPortName,
			Port:       exporterPort,
			TargetPort: intstr.FromString(metricsPortName),
			Protocol:   corev1.ProtocolTCP,
		})
	}
	return &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{
			Name:      clientServiceName(vc),
			Namespace: vc.Namespace,
			Labels:    labelsFor(vc),
		},
		Spec: corev1.ServiceSpec{
			Type:     corev1.ServiceTypeClusterIP,
			Selector: labelsFor(vc),
			Ports:    ports,
		},
	}
}

func primaryServiceName(vc *cachev1beta1.ValkeyCluster) string  { return vc.Name + "-primary" }
func replicasServiceName(vc *cachev1beta1.ValkeyCluster) string { return vc.Name + "-replicas" }

// buildRoleService is a ClusterIP Service that resolves to the data pods carrying
// a given role label (primary or replica). It backs the split endpoints for
// Replication: the cluster-wide client Service load-balances across EVERY pod,
// which is wrong both for a client that must reach the primary (writes) and for
// one that wants to spread reads across replicas only. `<cluster>-primary`
// selects the primary; `<cluster>-replicas` selects the replicas.
func buildRoleService(vc *cachev1beta1.ValkeyCluster, name, role string) *corev1.Service {
	port := valkeyClientPort(vc)
	selector := labelsFor(vc)
	selector[roleLabel] = role
	return &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: vc.Namespace,
			Labels:    labelsFor(vc),
		},
		Spec: corev1.ServiceSpec{
			Type:     corev1.ServiceTypeClusterIP,
			Selector: selector,
			Ports: []corev1.ServicePort{{
				Name:       appValkey,
				Port:       port,
				TargetPort: intstr.FromInt32(port),
				Protocol:   corev1.ProtocolTCP,
			}},
		},
	}
}

func buildPrimaryService(vc *cachev1beta1.ValkeyCluster) *corev1.Service {
	return buildRoleService(vc, primaryServiceName(vc), rolePrimary)
}

func buildReplicasService(vc *cachev1beta1.ValkeyCluster) *corev1.Service {
	return buildRoleService(vc, replicasServiceName(vc), roleReplica)
}

func buildConfigMap(vc *cachev1beta1.ValkeyCluster) *corev1.ConfigMap {
	return &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:      configMapName(vc),
			Namespace: vc.Namespace,
			Labels:    labelsFor(vc),
		},
		Data: map[string]string{
			valkeyConfFile: renderValkeyConf(vc),
		},
	}
}

// valkeyImageAtLeast reports whether the configured Valkey image tag is at least
// maj.min. Used to gate config directives (or directive VALUES) that only exist on
// newer Valkey — rendering an unknown directive/value makes valkey-server fatal at
// startup (verified: 8.0 dies on `shutdown-on-sigterm failover` and on
// `tls-auto-reload-interval`). Parsed conservatively: a digest pin, a non-numeric
// tag (latest/stable) or a missing tag returns false (assume old → omit the new
// directive), so an unparseable image never yields a pod that won't boot. Users on
// an exotic-but-new image can still set the directive via spec.config.
func valkeyImageAtLeast(image string, maj, min int) bool {
	if i := strings.IndexByte(image, '@'); i >= 0 {
		image = image[:i] // drop digest
	}
	colon := strings.LastIndexByte(image, ':')
	// A ':' before the last '/' is a registry host:port, not a tag.
	if colon < 0 || colon < strings.LastIndexByte(image, '/') {
		return false
	}
	parts := strings.SplitN(image[colon+1:], ".", 3)
	gotMaj, err := strconv.Atoi(parts[0])
	if err != nil {
		return false
	}
	gotMin := 0
	if len(parts) > 1 {
		// Take leading digits of the minor (tolerate suffixes like "1-rc1").
		m := parts[1]
		j := 0
		for j < len(m) && m[j] >= '0' && m[j] <= '9' {
			j++
		}
		gotMin, _ = strconv.Atoi(m[:j])
	}
	if gotMaj != maj {
		return gotMaj > maj
	}
	return gotMin >= min
}

func renderValkeyConf(vc *cachev1beta1.ValkeyCluster) string {
	var b strings.Builder
	if tlsEnabled(vc) {
		fmt.Fprintf(&b, "port 0\n")
		fmt.Fprintf(&b, "tls-port %d\n", valkeyTLSPort)
		fmt.Fprintf(&b, "tls-cluster yes\n")
		fmt.Fprintf(&b, "tls-cert-file %s/tls.crt\n", tlsMountPath)
		fmt.Fprintf(&b, "tls-key-file %s/tls.key\n", tlsMountPath)
		fmt.Fprintf(&b, "tls-ca-cert-file %s\n", caCertPath(vc))
		fmt.Fprintf(&b, "tls-replication yes\n")
		authClients := "optional"
		if vc.Spec.TLS.MutualTLS {
			authClients = "yes" // enforce mTLS: clients must present a CA-signed cert
		}
		fmt.Fprintf(&b, "tls-auth-clients %s\n", authClients)
		// Valkey 9.1+ reloads TLS material in a background thread on this interval
		// (seconds) — a belt-and-suspenders fallback to the operator's own
		// watch-driven CONFIG SET reload (AR5): if the operator is down during a
		// cert-manager renewal, the in-process timer still picks the new cert up
		// within the hour. Older Valkey lacks the directive and would fatal on it,
		// so gate on >= 9.1. Both paths just re-read the same mounted files.
		if valkeyImageAtLeast(vc.Spec.Image, 9, 1) {
			fmt.Fprintf(&b, "tls-auto-reload-interval %d\n", tlsAutoReloadIntervalSec)
		}
	} else {
		fmt.Fprintf(&b, "port %d\n", valkeyPort)
	}
	fmt.Fprintf(&b, "bind 0.0.0.0\n")
	fmt.Fprintf(&b, "protected-mode no\n")
	fmt.Fprintf(&b, "dir %s\n", dataMountPath)
	renderReplicationAuth(&b, vc)

	// Persist ACL state on the data PVC so users survive pod restarts.
	// `ACL SAVE` (called by ValkeyACLReconciler) writes here; Valkey loads
	// this file at startup. Without an aclfile, ACL changes are in-memory
	// only and lost on every restart — making the ValkeyACL CRD useless in
	// practice.
	fmt.Fprintf(&b, "aclfile %s/users.acl\n", dataMountPath)

	// Structured server logging (opt-in via spec.logging.format). `log-format
	// json` is a Valkey 9.1+ directive and an unsupported value fatals the
	// server, so gate the whole field on >= 9.1 (the simplest safe choice;
	// logfmt/legacy are the pre-9.1 defaults anyway). Overridable via spec.config.
	if vc.Spec.Logging != nil && vc.Spec.Logging.Format != "" && valkeyImageAtLeast(vc.Spec.Image, 9, 1) {
		fmt.Fprintf(&b, "log-format %s\n", vc.Spec.Logging.Format)
	}

	// Valkey 9.1+: pin the hashtable seed so a primary and its replicas return
	// identical SCAN/HSCAN/SSCAN/ZSCAN results, and the cluster SCAN cursor
	// fingerprint stays valid across the failovers and pod replacements the
	// operator itself drives (proactive rollout, scale-down, eviction). The
	// directive is immutable at runtime, so the seed must be stable for the
	// cluster's lifetime: derive it from the CR UID, which every pod — and every
	// replacement pod — shares. Older Valkey fatals on the unknown directive, so
	// gate on >= 9.1. Overridable via spec.config.
	if vc.UID != "" && valkeyImageAtLeast(vc.Spec.Image, 9, 1) {
		fmt.Fprintf(&b, "hash-seed %s\n", valkeyConfigArg(string(vc.UID)))
	}

	// Cluster-mode directives.
	if vc.Spec.Topology == cachev1beta1.TopologyCluster {
		fmt.Fprintf(&b, "cluster-enabled yes\n")
		fmt.Fprintf(&b, "cluster-config-file %s/nodes.conf\n", dataMountPath)
		// 5s, not the upstream 15s default: inside a k8s cluster the pod
		// network is low-latency, so a tighter timeout detects a dead shard
		// primary (and triggers failover) much faster without meaningful
		// false-positive risk. Overridable via spec.config.
		fmt.Fprintf(&b, "cluster-node-timeout 5000\n")
		// Durable profile requires full coverage; Cache prefers availability.
		if vc.Spec.Profile == cachev1beta1.ProfileDurable {
			fmt.Fprintf(&b, "cluster-require-full-coverage yes\n")
		} else {
			fmt.Fprintf(&b, "cluster-require-full-coverage no\n")
		}
		// Disable replica auto-migration for managed clusters. Default `yes`
		// (historical) lets a replica jump to an orphaned primary AND makes a
		// primary that loses its last slots (e.g. drained during scale-down)
		// auto-demote to a replica of whoever took those slots — so the operator's
		// view of the topology diverges from the live cluster mid-reshard (root of
		// C3/C4). With `no` the emptied primary stays an empty primary (role does
		// not flip, dbsize does not grow): scale-down is deterministic — drain
		// slots (ASM), then CLUSTER FORGET + remove the node. Old directive, works
		// on all versions. Confirmed by upstream maintainer (valkey-operator #216).
		// Overridable via spec.config.
		fmt.Fprintf(&b, "cluster-allow-replica-migration no\n")
		// Cache profile is availability-first: disable the replica-validity gate
		// (factor 0) so a replica will failover regardless of how stale its last
		// contact with the primary was — the same trade-off as
		// cluster-require-full-coverage no. The default gate (factor 10) refuses to
		// promote a replica once (now - last_primary_contact) exceeds
		// cluster-node-timeout * factor + repl-ping-replica-period, which under a
		// partition/chaos window can leave NO valid replica and a stuck shard with
		// no election. Durable keeps the default gate: promoting an arbitrarily
		// stale replica would silently lose acknowledged writes, violating the
		// Durable contract. Old, stable directive (accepted on all versions, no
		// gate). Overridable via spec.config. Confirmed upstream (valkey-operator
		// #216 / PR #222).
		if vc.Spec.Profile != cachev1beta1.ProfileDurable {
			fmt.Fprintf(&b, "cluster-replica-validity-factor 0\n")
		}
		// Valkey 9.0+: on SIGTERM a cluster primary does a graceful manual failover
		// to an up-to-date replica before shutting down — a node-local safety net
		// for OUT-OF-BAND descheduling (node drain / eviction / preemption /
		// `kubectl delete pod`) that the operator's proactive rollout does not see.
		// Only fires if this node is still a primary, so it never races a failover
		// the operator already performed. Needs terminationGracePeriodSeconds >=
		// cluster-manual-failover-timeout (default 5s; the pod default 30s covers
		// it). The `failover` value is 9.0+ (8.x fatals on it), so gate.
		// Overridable via spec.config.
		if valkeyImageAtLeast(vc.Spec.Image, 9, 0) {
			// Durable additionally refuses an UNSAFE clean exit (`safe`): a primary
			// that still owns slots will not shut down quietly, so out-of-band
			// descheduling that cannot fail over becomes visible instead of silently
			// dropping a slot owner. `safe` COMPLEMENTS `failover` (it does not
			// replace it) and only widens the failover window — the kubelet still
			// SIGKILLs once terminationGracePeriodSeconds expires, so it is
			// defence-in-depth, not a hard block, and it does not cover hibernate
			// (scale-to-0 tears every pod down at once). Cache stays on `failover`
			// alone: it is availability-first and `safe` would stall a drain. Both
			// values are 9.0+; `safe` is documented for cluster mode only, which is
			// exactly this block.
			if vc.Spec.Profile == cachev1beta1.ProfileDurable {
				fmt.Fprintf(&b, "shutdown-on-sigterm failover safe\n")
			} else {
				fmt.Fprintf(&b, "shutdown-on-sigterm failover\n")
			}
		}
		// Valkey 9.1+: on a tmpfs/ephemeral data dir the cluster-config file
		// (nodes.conf) is not durable anyway, and the default `sync` behavior
		// CRASHES the node when that file's save fails. `best-effort` keeps an
		// availability-first memory-backed (Cache) pod serving and only logs the
		// failure — the same trade-off as cluster-require-full-coverage no.
		// Durable/PVC clusters keep the safe `sync` default. Gate on >= 9.1
		// (older Valkey fatals on the unknown directive). Overridable via spec.config.
		if usesMemoryStorage(vc) && valkeyImageAtLeast(vc.Spec.Image, 9, 1) {
			fmt.Fprintf(&b, "cluster-config-save-behavior best-effort\n")
		}
	}

	// Profile-driven persistence defaults; explicit Storage.Mode overrides.
	b.WriteString(renderPersistenceConf(vc))

	// Profile-driven defaults for eviction & maxmemory unless overridden by Config.
	cfg := vc.Spec.Config
	if cfg == nil {
		cfg = map[string]string{}
	}
	if _, ok := cfg["maxmemory-policy"]; !ok {
		if vc.Spec.Profile == cachev1beta1.ProfileDurable {
			cfg["maxmemory-policy"] = "noeviction"
		} else {
			cfg["maxmemory-policy"] = "allkeys-lru"
		}
	}
	if _, ok := cfg["maxmemory"]; !ok {
		if mm := computeMaxmemory(vc); mm != "" {
			cfg["maxmemory"] = mm
		}
	}
	// Replication backlog. The upstream 1MB default is far too small for a
	// k8s deployment: pods are restarted routinely (rollouts, evictions,
	// rescheduling), and a 1MB backlog overflows in seconds under load, so a
	// reconnecting replica misses the PSYNC window and does a FULL resync
	// (BGSAVE + RDB transfer + CoW spike on the primary). Sizing it to the
	// instance keeps reconnects as cheap partial resyncs. Only topologies
	// that actually have replicas allocate a backlog (Standalone never does),
	// so this is a no-op for single-node clusters. Overridable via spec.config.
	if _, ok := cfg["repl-backlog-size"]; !ok {
		if vc.Spec.Topology != cachev1beta1.TopologyStandalone {
			if bl := computeReplBacklog(vc); bl != "" {
				cfg["repl-backlog-size"] = bl
			}
		}
	}

	keys := make([]string, 0, len(cfg))
	for k := range cfg {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		fmt.Fprintf(&b, "%s %s\n", k, cfg[k])
	}
	return b.String()
}

// renderPersistenceConf returns the appendonly and save directives of the
// cluster's persistence mode. spec.config.save replaces the mode's snapshot
// schedule: valkey.conf adds up the save lines after the first one, so writing
// the mode's schedule as well would keep it next to the user's. A blank
// spec.config.save (empty or only spaces) keeps the mode's schedule: its bare
// save line changes nothing.
func renderPersistenceConf(vc *cachev1beta1.ValkeyCluster) string {
	mode := persistenceMode(vc)
	conf := "appendonly no\n"
	if mode == storageModeAOF || mode == storageModeBoth {
		conf = "appendonly yes\n"
	}
	if strings.TrimSpace(vc.Spec.Config["save"]) != "" {
		return conf
	}
	if mode == storageModeAOF || mode == storageModeNone {
		return conf + "save \"\"\n"
	}
	return conf + "save " + defaultSaveSchedule + "\n"
}

// persistenceMode returns the effective persistence mode for this cluster.
func persistenceMode(vc *cachev1beta1.ValkeyCluster) string {
	// A tmpfs data dir (storage.medium=Memory) is ephemeral RAM — persisting
	// RDB/AOF there is pointless (lost on restart) and wastes memory, so force
	// persistence off regardless of the requested mode.
	if usesMemoryStorage(vc) {
		return storageModeNone
	}
	if vc.Spec.Storage != nil && vc.Spec.Storage.Mode != "" {
		return vc.Spec.Storage.Mode
	}
	if vc.Spec.Profile == cachev1beta1.ProfileDurable {
		return storageModeBoth
	}
	return storageModeNone
}

// computeMaxmemory returns 60% of the memory limit as a maxmemory value.
// Leaves room for fragmentation, COW during fork, and replication buffers.
func computeMaxmemory(vc *cachev1beta1.ValkeyCluster) string {
	lim, ok := vc.Spec.Resources.Limits[corev1.ResourceMemory]
	if !ok || lim.IsZero() {
		return ""
	}
	bytes := lim.Value() * 60 / 100
	if bytes <= 0 {
		return ""
	}
	return fmt.Sprintf("%db", bytes)
}

// computeReplBacklog sizes the replication backlog to the instance instead of
// leaving the 1MB upstream default. It returns ~1/16 of the memory limit,
// clamped to [16MB, 256MB]: large enough that a routine pod restart reconnects
// via partial resync rather than a full RDB transfer, small enough that it
// stays a minor slice of the footprint even on dev-sized instances (the
// backlog counts toward used_memory/RSS). Returns "" if no memory limit is
// set, in which case the upstream default stands.
func computeReplBacklog(vc *cachev1beta1.ValkeyCluster) string {
	lim, ok := vc.Spec.Resources.Limits[corev1.ResourceMemory]
	if !ok || lim.IsZero() {
		return ""
	}
	const minBytes = 16 * 1024 * 1024
	const maxBytes = 256 * 1024 * 1024
	// ~1/16 of the memory limit, clamped to [minBytes, maxBytes].
	bytes := min(max(lim.Value()/16, minBytes), maxBytes)
	return fmt.Sprintf("%db", bytes)
}

// renderInitScript produces a shell script that the initContainer runs to
// compose the per-pod runtime config from the shared valkey.conf ConfigMap.
// Putting this in an initContainer (rather than as a script inside the
// ConfigMap, which is an anti-pattern for CVE scanners and immutable-image
// policies) keeps the runtime image clean and the script trivial.
//   - Replication/Standalone: pod-0 is primary, others add `replicaof pod-0`.
//     The operator's failover loop later may rewrite roles via REPLICAOF.
//   - Cluster: no replicaof — bootstrap Job calls `valkey-cli --cluster create`
//     once all pods are up; here we only announce stable DNS for gossip.
func renderInitScript(vc *cachev1beta1.ValkeyCluster) string {
	port := valkeyClientPort(vc)
	headless := headlessServiceName(vc)
	stsName := statefulSetName(vc)

	// Compose the runtime config and seed the ACL file. Valkey applies
	// `requirepass` first, then loads `aclfile`, and the aclfile is
	// authoritative — so an empty users.acl resets the `default` user to
	// `nopass` and silently overrides requirepass (default user ends up with no
	// password). When a password is configured we therefore seed the default
	// user (carrying that password) into users.acl, but only when the file is
	// absent/empty so a persisted `ACL SAVE` (written by ValkeyACLReconciler) is
	// never clobbered on restart. With no password the default user must stay
	// nopass, matching auth-disabled intent: we leave a new file empty, and on a
	// volume seeded while auth was on we drop the operator-managed users (an
	// absent default user is nopass) and keep the others. The file must exist
	// regardless — Valkey refuses to start if aclfile points at nothing.
	// For Sentinel topology, seed a dedicated least-data-exposure ACL user that
	// Sentinel uses to reach the master (sentinel auth-user). It gets the minimal
	// per-command set Sentinel needs (sentinelACLCommands) plus all pub/sub
	// channels (&*, for __sentinel__:hello) but NO key glob — so it cannot read
	// or write your data, unlike the default user. (S1 hardening.)
	sentinelSeed, sentinelReseed := "", ""
	if vc.Spec.Topology == cachev1beta1.TopologySentinel {
		sentinelSeed = fmt.Sprintf("    echo \"user %s on #$PW_HASH &* %s\" >> %s/users.acl\n",
			sentinelACLUser, sentinelACLCommands, dataMountPath)
		sentinelReseed = fmt.Sprintf("    echo \"user %s on #$PW_HASH &* %s\" >> %s/users.acl.new\n",
			sentinelACLUser, sentinelACLCommands, dataMountPath)
	}
	// Every replicating topology (all but Standalone) also seeds the dedicated
	// replication user a replica authenticates as (masteruser) — minimal commands,
	// no key glob, so it is far less exposed than the default user.
	replSeed, replReseed := "", ""
	if topologyReplicates(vc) {
		replSeed = fmt.Sprintf("    echo \"user %s on #$PW_HASH %s\" >> %s/users.acl\n",
			replicationACLUser, replicationACLCommands, dataMountPath)
		replReseed = fmt.Sprintf("    echo \"user %s on #$PW_HASH %s\" >> %s/users.acl.new\n",
			replicationACLUser, replicationACLCommands, dataMountPath)
	}
	managedSeed := sentinelSeed + replSeed
	managedReseed := sentinelReseed + replReseed
	// Extra operator-managed user names for the reseed grep (the template already
	// lists `default`). Listing a user that isn't in the file is harmless.
	managedUsersRe := fmt.Sprintf("%s|%s", sentinelACLUser, replicationACLUser)
	// users.acl seeding. Valkey applies `requirepass` first, then loads the
	// aclfile, and the aclfile is authoritative — so the operator-managed users
	// (default, plus the Sentinel and replication users) carry the password as a
	// SHA-256 hash here.
	// When the password changes (e.g. a rotated auth.existingSecret, which
	// triggers a rollout) the seeded hash no longer matches,
	// so we rewrite ONLY the operator-managed user lines and preserve any other
	// users an `ACL SAVE` persisted (the ValkeyACL CRD). The init runs locally in
	// the pod, so no live authentication (and thus no knowledge of the old
	// password) is needed.
	common := fmt.Sprintf(`set -eu
umask 077
%[6]scp %[1]s/valkey.conf %[2]s/runtime.conf
chmod 600 %[2]s/runtime.conf
if [ -n "${VALKEY_PASSWORD:-}" ]; then
  PASSWORD_ARG=$(printf '%%s' "$VALKEY_PASSWORD" | valkey_config_arg)
  printf 'requirepass %%s\nmasterauth %%s\n' "$PASSWORD_ARG" "$PASSWORD_ARG" >> %[2]s/runtime.conf
  PW_HASH=$(printf '%%s' "$VALKEY_PASSWORD" | sha256sum | awk '{print $1}')
  if [ ! -s %[2]s/users.acl ]; then
    echo "user default on #$PW_HASH ~* &* +@all" > %[2]s/users.acl
%[3]s  elif ! grep -q "^user default on #$PW_HASH " %[2]s/users.acl; then
    grep -vE "^user (default|%[5]s) " %[2]s/users.acl > %[2]s/users.acl.new || true
    echo "user default on #$PW_HASH ~* &* +@all" >> %[2]s/users.acl.new
%[4]s    mv %[2]s/users.acl.new %[2]s/users.acl
  fi
elif [ ! -s %[2]s/users.acl ]; then
  : > %[2]s/users.acl
elif grep -qE "^user (default|%[5]s) " %[2]s/users.acl; then
  grep -vE "^user (default|%[5]s) " %[2]s/users.acl > %[2]s/users.acl.new || true
  mv %[2]s/users.acl.new %[2]s/users.acl
fi
%[7]s
	`, configMountPath, dataMountPath, managedSeed, managedReseed, managedUsersRe, shellConfigArg, internalACLInit(vc))

	// Multi-region: every pod (including pod-0) replicates from an external
	// primary. Local primary/replica entrypoint logic is bypassed.
	// The source password (if any) is delivered via the SOURCE_PASSWORD env
	// var so it never lands in the ConfigMap.
	if vc.Spec.ReplicateFrom != nil {
		extPort := vc.Spec.ReplicateFrom.Port
		if extPort == 0 {
			extPort = 6379
		}
		tlsLine := ""
		if vc.Spec.ReplicateFrom.TLS {
			tlsLine = "echo \"tls-replication yes\" >> " + dataMountPath + "/runtime.conf\n"
		}
		// S4: when the source primary is signed by its own CA, build a combined
		// trust bundle (local CA + source CA) on the data PVC. renderValkeyConf
		// already points tls-ca-cert-file at this bundle (caCertPath), so the file
		// only needs to exist before valkey-server starts — the config-init
		// container completes first, guaranteeing that.
		caMergeLine := ""
		if sourceCAMergeEnabled(vc) {
			caMergeLine = fmt.Sprintf("cat %s/%s %s/%s > %s\n",
				tlsMountPath, secretKeyTLSCACert, sourceCAMountPath, secretKeyTLSCACert, caCertPath(vc))
		}
		return common + fmt.Sprintf(`echo "replicaof %[1]s %[2]d" >> %[3]s/runtime.conf
if [ -n "${SOURCE_PASSWORD:-}" ]; then
  SOURCE_PASSWORD_ARG=$(printf '%%s' "$SOURCE_PASSWORD" | valkey_config_arg)
  echo "masterauth ${SOURCE_PASSWORD_ARG}" >> %[3]s/runtime.conf
fi
%[4]s%[5]s`, vc.Spec.ReplicateFrom.Host, extPort, dataMountPath, tlsLine, caMergeLine)
	}

	if vc.Spec.Topology == cachev1beta1.TopologyCluster {
		// The headless service that backs a pod's stable DNS differs by layout:
		// single-STS pods sit behind the one cluster headless; per-shard pods
		// (ADR 0005) sit behind their shard's headless, whose name equals the
		// pod's StatefulSet name = HOSTNAME with the trailing "-<ordinal>" removed
		// (${HOSTNAME%-*}). The cluster-announce-hostname MUST match the pod's real
		// DNS or cross-shard MOVED redirects and replica links resolve nowhere.
		svcPart := headless
		if perShardEnabled(vc) {
			svcPart = "${HOSTNAME%-*}"
		}
		return common + fmt.Sprintf(`ANNOUNCE_HOST="${HOSTNAME}.%[1]s.${POD_NAMESPACE}.svc.cluster.local"
{
  echo "cluster-announce-hostname ${ANNOUNCE_HOST}"
  echo "cluster-preferred-endpoint-type hostname"
  echo "cluster-announce-port %[2]d"
  echo "cluster-announce-bus-port %[3]d"
} >> %[4]s/runtime.conf
`, svcPart, port, clusterBusPort, dataMountPath)
	}

	if vc.Spec.Topology == cachev1beta1.TopologySentinel && vc.Spec.Sentinel != nil {
		return common + renderSentinelDataRole(vc)
	}

	return common + fmt.Sprintf(`ORDINAL="${HOSTNAME##*-}"
if [ "$ORDINAL" != "0" ]; then
  echo "replicaof %[1]s-0.%[2]s.${POD_NAMESPACE}.svc.cluster.local %[3]d" >> %[4]s/runtime.conf
fi
`, stsName, headless, port, dataMountPath)
}

// sentinelPrimaryWaitSeconds bounds how long a data pod's init waits for the
// Sentinels to report a reachable primary (see renderSentinelDataRole).
const sentinelPrimaryWaitSeconds = 90

// renderSentinelDataRole is the tail of the data pods' init script in the
// Sentinel topology. It decides how the pod starts:
//   - it announces its stable DNS name (replica-announce-ip), so the primary
//     reports it by name and Sentinel keeps one entry per pod whatever its IP;
//   - it asks the Sentinels for the current primary (highest config-epoch) and
//     replicates from it, or starts as the primary when that is this pod. An
//     answer that is neither this pod nor a reachable primary (a primary that is
//     restarting is still reported under its old IP) is retried until the
//     Sentinels fail over, for up to sentinelPrimaryWaitSeconds. Only
//     when no Sentinel answers (first bootstrap) does pod-0 start as the primary
//     and the others replicate from pod-0;
//   - a pod that starts as a replica with persistence off drops dump.rdb, which
//     only holds the RDB of an earlier resync, so it never serves stale data.
func renderSentinelDataRole(vc *cachev1beta1.ValkeyCluster) string {
	port := valkeyClientPort(vc)
	dropRDB := ""
	if persistenceMode(vc) == storageModeNone {
		dropRDB = fmt.Sprintf("  rm -f %s/dump.rdb\n", dataMountPath)
	}
	return sentinelDiscoveryFuncs(vc) + fmt.Sprintf(`ORDINAL="${HOSTNAME##*-}"
echo "replica-announce-ip ${SELF}" >> %[1]s/runtime.conf
# A primary that restarts is still reported under its old address until the
# Sentinels fail over, so only trust an answer that is this pod or a reachable
# primary, and give the Sentinels time to fail over otherwise.
DEADLINE=$(($(date +%%s) + %[2]d))
while :; do
  query_sentinels
  if [ -z "$BEST_HOST" ] || is_self "$BEST_HOST" || is_primary "$BEST_HOST" "$BEST_PORT"; then
    break
  fi
  if [ "$(date +%%s)" -ge "$DEADLINE" ]; then
    echo "the Sentinels still report $BEST_HOST:$BEST_PORT, which is not a reachable primary; falling back to pod-0"
    BEST_HOST=""
    break
  fi
  echo "waiting for the Sentinels to report a reachable primary (now $BEST_HOST:$BEST_PORT)"
  sleep 3
done
refuse_on_auth_rejection
PRIMARY=""
if [ -n "$BEST_HOST" ]; then
  if is_self "$BEST_HOST"; then
    echo "starting as the primary, as reported by the Sentinels (config-epoch $BEST_EPOCH)"
  else
    name_of_best
    PRIMARY="$BEST_HOST $BEST_PORT"
    echo "replicating from $PRIMARY, as reported by the Sentinels (config-epoch $BEST_EPOCH)"
  fi
elif [ "$ORDINAL" != "0" ]; then
  PRIMARY="%[3]s-0.%[4]s.${POD_NAMESPACE}.svc.cluster.local %[5]d"
fi
if [ -n "$PRIMARY" ]; then
  echo "replicaof $PRIMARY" >> %[1]s/runtime.conf
%[6]sfi
`, dataMountPath, sentinelPrimaryWaitSeconds, statefulSetName(vc), headlessServiceName(vc), port, dropRDB)
}

// sentinelDiscoveryFuncs defines the shell helpers the data pods use to find the
// primary through the Sentinels: SELF (this pod's DNS name), query_sentinels
// (the highest config-epoch answer, in BEST_HOST/BEST_PORT/BEST_EPOCH),
// is_self, is_primary and name_of_best.
func sentinelDiscoveryFuncs(vc *cachev1beta1.ValkeyCluster) string {
	auth := ""
	if vc.Spec.AuthEnabled() {
		auth = noAuthWarningArgs
	}
	tlsArgs := ""
	if tlsEnabled(vc) {
		tlsArgs = fmt.Sprintf(" --tls --cacert %[1]s/%[2]s --cert %[1]s/%[3]s --key %[1]s/%[4]s",
			tlsMountPath, secretKeyTLSCACert, secretKeyTLSCert, secretKeyTLSKey)
	}
	return fmt.Sprintf(`SELF="${HOSTNAME}.%[1]s.${POD_NAMESPACE}.svc.cluster.local"
SEN=%[2]s
query_sentinels() {
  BEST_EPOCH=-1
  BEST_HOST=""
  BEST_PORT=""
  # Sentinels that answered but rejected the password (NOAUTH/WRONGPASS). Such
  # a reply is not "no Sentinel": the cluster exists and holds a primary, the
  # password just does not match yet (rotation or auth change in progress).
  AUTH_REJECTED=0
  # Sentinels that answered, and whether any of them knows a replica
  # (num-slaves, -1 when missing from the reply, counted as known).
  ANSWERED=0
  REPLICA_KNOWN=0
  # The Sentinel count is not rendered here: it would put spec.sentinel.replicas
  # in the pod template and roll the data pods on every Sentinel scale. Start
  # at the CRD minimum and raise the bound to what the Sentinels report.
  i=0
  n=3
  while [ "$i" -lt "$n" ]; do
    OUT=$(timeout 3 valkey-cli -h "$SEN-$i.$SEN" -p %[3]d%[4]s%[5]s SENTINEL MASTER %[6]s 2>/dev/null || true)
    case "$OUT" in
      *NOAUTH*|*WRONGPASS*) AUTH_REJECTED=$((AUTH_REJECTED + 1)) ;;
    esac
    set -- $(printf '%%s\n' "$OUT" | awk 'NR %% 2 == 1 { k = $0 } NR %% 2 == 0 { v[k] = $0 } END { if (v["ip"] != "" && v["config-epoch"] ~ /^[0-9]+$/ && v["num-other-sentinels"] ~ /^[0-9]+$/) print v["ip"], v["port"], v["config-epoch"], v["num-other-sentinels"], (v["num-slaves"] ~ /^[0-9]+$/ ? v["num-slaves"] : -1) }')
    if [ "$#" -eq 5 ]; then
      ANSWERED=$((ANSWERED + 1))
      if [ "$5" -ne 0 ]; then
        REPLICA_KNOWN=1
      fi
      if [ "$(($4 + 1))" -gt "$n" ]; then
        n=$(($4 + 1))
      fi
      if [ "$3" -gt "$BEST_EPOCH" ]; then
        BEST_HOST=$1
        BEST_PORT=$2
        BEST_EPOCH=$3
      fi
    fi
    i=$((i + 1))
  done
}
# Exit (the pod restarts and retries) when no Sentinel gave an answer but some
# rejected the password: starting as a first-bootstrap primary then would run
# a second primary next to the real one, with whatever is on disk.
refuse_on_auth_rejection() {
  if [ -z "$BEST_HOST" ] && [ "$AUTH_REJECTED" -gt 0 ]; then
    echo "$AUTH_REJECTED Sentinel(s) rejected the password and none reported a primary: not starting as a first-bootstrap primary, retrying" >&2
    exit 1
  fi
}
is_self() {
  [ "$1" = "$SELF" ] || hostname -i 2>/dev/null | tr ' ' '\n' | grep -qxF "$1"
}
is_primary() {
  [ "$(timeout 3 valkey-cli -h "$1" -p "$2"%[4]s%[5]s ROLE 2>/dev/null | head -n 1)" = master ]
}
# The Sentinels report a primary by IP until a failover promotes a pod that
# announces its name. Follow the pod's name instead, so the link survives that
# pod getting a new IP. The primary tells its own name (replica-announce-ip);
# it is kept only when it is one of our pods and resolves to that IP.
name_of_best() {
  NAME=$(timeout 3 valkey-cli -h "$BEST_HOST" -p "$BEST_PORT"%[4]s%[5]s CONFIG GET replica-announce-ip 2>/dev/null | sed -n 2p)
  case "$NAME" in
    %[7]s-*.%[1]s.${POD_NAMESPACE}.svc.cluster.local) ;;
    *) return ;;
  esac
  if getent hosts "$NAME" 2>/dev/null | awk '{ print $1 }' | grep -qxF "$BEST_HOST"; then
    BEST_HOST=$NAME
  fi
}
`, headlessServiceName(vc), sentinelStatefulSetName(vc), sentinelListenPort(vc),
		tlsArgs, auth, sentinelMasterName, statefulSetName(vc))
}

// sentinelPrimaryGuardActive reports whether the data container starts through
// renderSentinelPrimaryGuard: the Sentinel topology with persistence off.
func sentinelPrimaryGuardActive(vc *cachev1beta1.ValkeyCluster) bool {
	return vc.Spec.Topology == cachev1beta1.TopologySentinel && vc.Spec.Sentinel != nil &&
		vc.Spec.ReplicateFrom == nil && persistenceMode(vc) == storageModeNone
}

// renderSentinelPrimaryGuard is the data container's entrypoint in the Sentinel
// topology with persistence off. It runs on every container start, including a
// restart in place (OOMKill, failed liveness probe) that does not run the init
// container again. With persistence off, dump.rdb only holds the RDB of an
// earlier resync, so:
//   - a pod that starts as a replica drops it, and resyncs from its primary;
//   - a pod the Sentinels still report as the primary must not come back as
//     the primary with that RDB, or with no data, because its replicas would
//     resync from it. It waits without listening, the Sentinels see the primary
//     down and promote a replica that holds the data, and the pod then starts
//     as a replica of it. With no failover before the deadline it starts as
//     the primary with what is on disk.
//
// A Sentinel only promotes a replica it knows, and it learns replicas from the
// primary's INFO, which this pod does not serve while it waits. So when every
// Sentinel answers and none knows a replica, no failover can come and the pod
// starts as the primary at once. This is the first bootstrap: the Sentinels
// start out monitoring pod-0 from the ConfigMap, with no replica, and would
// otherwise hold pod-0 back for the whole deadline. When no Sentinel answers
// yet, pod-0 starts as the primary, as before.
func renderSentinelPrimaryGuard(vc *cachev1beta1.ValkeyCluster) string {
	return "set -eu\n" + sentinelDiscoveryFuncs(vc) + fmt.Sprintf(`CONF=%[1]s/runtime.conf
if grep -q '^replicaof ' "$CONF"; then
  rm -f %[1]s/dump.rdb
else
  query_sentinels
  refuse_on_auth_rejection
  if [ -n "$BEST_HOST" ] && is_self "$BEST_HOST"; then
    DEADLINE=$(($(date +%%s) + %[2]d))
    WAITING=""
    while :; do
      if [ "$ANSWERED" -ge "$n" ] && [ "$REPLICA_KNOWN" -eq 0 ] && [ -n "$BEST_HOST" ] && is_self "$BEST_HOST"; then
        echo "all $n Sentinels answered and none knows a replica to promote: starting as the primary with the data on disk"
        break
      fi
      if [ -z "$WAITING" ]; then
        echo "persistence is off and the Sentinels report this pod as the primary: waiting for them to fail over to a replica that holds the data"
        WAITING=1
      fi
      sleep 3
      query_sentinels
      if [ -n "$BEST_HOST" ] && ! is_self "$BEST_HOST" && is_primary "$BEST_HOST" "$BEST_PORT"; then
        name_of_best
        echo "replicating from $BEST_HOST $BEST_PORT, promoted by the Sentinels (config-epoch $BEST_EPOCH)"
        echo "replicaof $BEST_HOST $BEST_PORT" >> "$CONF"
        rm -f %[1]s/dump.rdb
        break
      fi
      if [ "$(date +%%s)" -ge "$DEADLINE" ]; then
        echo "no failover within %[2]d s: starting as the primary with the data on disk"
        break
      fi
    done
  fi
fi
exec valkey-server "$CONF"
`, dataMountPath, sentinelPrimaryWaitSeconds)
}

// totalReplicas returns the spec-desired pod count: the value we want once
// the cluster has converged. Cluster topology computes it from
// shards*(1+replicasPerShard); others use Spec.Replicas directly.
func totalReplicas(vc *cachev1beta1.ValkeyCluster) int32 {
	if vc.Spec.Topology != cachev1beta1.TopologyCluster {
		return vc.Spec.Replicas
	}
	var shards, perShard int32
	if vc.Spec.Shards != nil {
		shards = *vc.Spec.Shards
	}
	if vc.Spec.ReplicasPerShard != nil {
		perShard = *vc.Spec.ReplicasPerShard
	}
	return shards * (1 + perShard)
}

// statefulSetReplicas returns the count we actually set on the StatefulSet.
// For Cluster topology during scale-down we hold the pod count at the
// previously-known size (Status.LastAppliedReplicas) until the operator's
// scale-down Job has reshard'ed slots away and del-node'd the leaving pods.
// Otherwise the StatefulSet controller would happily delete pods that still
// own slots, which is a data-loss bug.
func statefulSetReplicas(vc *cachev1beta1.ValkeyCluster) int32 {
	desired := totalReplicas(vc)
	if vc.Spec.Topology == cachev1beta1.TopologyCluster &&
		vc.Status.LastAppliedReplicas > desired {
		return vc.Status.LastAppliedReplicas
	}
	return desired
}

// updateStrategyFor selects the StatefulSet rollout strategy. OnDelete hands the
// rollout to the operator (ADR 0004 proactive failover); otherwise the STS
// controller drives a RollingUpdate.
func updateStrategyFor(proactive bool) appsv1.StatefulSetUpdateStrategy {
	if proactive {
		return appsv1.StatefulSetUpdateStrategy{Type: appsv1.OnDeleteStatefulSetStrategyType}
	}
	return appsv1.StatefulSetUpdateStrategy{Type: appsv1.RollingUpdateStatefulSetStrategyType}
}

// valkeyRunAsID is the uid/gid the Valkey image runs as; kept as the historical
// default so existing clusters don't change identity when the restricted-PSA
// defaults are applied.
const valkeyRunAsID int64 = 1000

// clusterShutdownGraceSeconds is the pod terminationGracePeriodSeconds for
// Cluster pods on Valkey 9.0+, where a primary performs a graceful manual
// failover on SIGTERM (shutdown-on-sigterm failover). It must exceed
// cluster-manual-failover-timeout (default 5s) plus snapshot/fsync and kubelet
// overhead so the kubelet does not SIGKILL the pod mid-failover. 30s equals the
// k8s default (so drain times do not regress) but is now explicit and
// guaranteed rather than resting on that default coincidence.
const clusterShutdownGraceSeconds int64 = 30

// clusterShutdownGracePeriod returns the pod terminationGracePeriodSeconds for
// Cluster pods on Valkey 9.0+ (graceful SIGTERM failover), else nil (k8s
// default). Shared by the single-STS and per-shard StatefulSets.
func clusterShutdownGracePeriod(vc *cachev1beta1.ValkeyCluster) *int64 {
	if vc.Spec.Topology == cachev1beta1.TopologyCluster && valkeyImageAtLeast(vc.Spec.Image, 9, 0) {
		return new(clusterShutdownGraceSeconds)
	}
	return nil
}

// podSecurityContext returns the pod-level security context for Valkey pods: the
// user's spec.podSecurityContext if set, else a restricted-PSA-compatible default
// that preserves the historical fsGroup/runAsUser 1000.
func podSecurityContext(vc *cachev1beta1.ValkeyCluster) *corev1.PodSecurityContext {
	if vc.Spec.PodSecurityContext != nil {
		return vc.Spec.PodSecurityContext
	}
	return &corev1.PodSecurityContext{
		FSGroup:        new(valkeyRunAsID),
		RunAsUser:      new(valkeyRunAsID),
		RunAsNonRoot:   new(true),
		SeccompProfile: &corev1.SeccompProfile{Type: corev1.SeccompProfileTypeRuntimeDefault},
	}
}

// containerSecurityContext returns the container-level security context applied to
// every operator-managed Valkey container: the user's
// spec.containerSecurityContext if set, else a restricted-PSA-compatible default.
func containerSecurityContext(vc *cachev1beta1.ValkeyCluster) *corev1.SecurityContext {
	if vc.Spec.ContainerSecurityContext != nil {
		return vc.Spec.ContainerSecurityContext
	}
	return &corev1.SecurityContext{
		AllowPrivilegeEscalation: new(false),
		RunAsNonRoot:             new(true),
		Capabilities:             &corev1.Capabilities{Drop: []corev1.Capability{"ALL"}},
		SeccompProfile:           &corev1.SeccompProfile{Type: corev1.SeccompProfileTypeRuntimeDefault},
	}
}

// applyContainerSecurityContext sets sc on every container in the given slices.
func applyContainerSecurityContext(sc *corev1.SecurityContext, groups ...[]corev1.Container) {
	for _, g := range groups {
		for i := range g {
			g[i].SecurityContext = sc
		}
	}
}

func buildStatefulSet(vc *cachev1beta1.ValkeyCluster, configHash string, proactive bool) *appsv1.StatefulSet {
	labels := labelsFor(vc)
	replicas := statefulSetReplicas(vc)
	podAnnotations := map[string]string{}
	if configHash != "" {
		podAnnotations[configHashAnnotation] = configHash
	}
	// Restart request: propagate the CR's restart token into the pod template so
	// a new token rolls the StatefulSet (same mechanism as config-hash). The
	// value living in the template makes this idempotent — same token, no roll.
	if v := vc.Annotations[restartAnnotation]; v != "" {
		podAnnotations[restartedAtPodAnnotation] = v
	}
	port := valkeyClientPort(vc)

	envVars := []corev1.EnvVar{
		{Name: "POD_NAMESPACE", ValueFrom: &corev1.EnvVarSource{FieldRef: &corev1.ObjectFieldSelector{FieldPath: "metadata.namespace"}}},
	}
	// Multi-region: surface the source primary's password to the init script
	// via env so it can compose masterauth without leaking through ConfigMap.
	if r := vc.Spec.ReplicateFrom; r != nil && r.PasswordSecret != nil {
		key := r.PasswordSecret.Key
		if key == "" {
			key = secretKeyPassword
		}
		envVars = append(envVars, corev1.EnvVar{
			Name: "SOURCE_PASSWORD",
			ValueFrom: &corev1.EnvVarSource{
				SecretKeyRef: &corev1.SecretKeySelector{
					LocalObjectReference: corev1.LocalObjectReference{Name: r.PasswordSecret.Name},
					Key:                  key,
				},
			},
		})
	}
	configInitEnv := append([]corev1.EnvVar(nil), envVars...)
	if vc.Spec.AuthEnabled() {
		configInitEnv = append(configInitEnv, corev1.EnvVar{
			Name:      envValkeyPassword,
			ValueFrom: secretRef(authSecretName(vc), secretKeyPassword),
		})
	}

	if vc.Spec.AuthEnabled() {
		configInitEnv = append(configInitEnv, internalAuthPasswordEnv(vc))
	}

	containerPorts := []corev1.ContainerPort{{
		Name:          appValkey,
		ContainerPort: port,
		Protocol:      corev1.ProtocolTCP,
	}}
	if vc.Spec.Topology == cachev1beta1.TopologyCluster {
		containerPorts = append(containerPorts, corev1.ContainerPort{
			Name:          gossipPortName,
			ContainerPort: clusterBusPort,
			Protocol:      corev1.ProtocolTCP,
		})
	}

	// Init containers: optional restore step (download an RDB from S3 onto
	// the data PVC) followed by the config-init step that generates the
	// per-pod runtime.conf. The restore step is idempotent — it skips when
	// /data/dump.rdb already exists, so a re-create of the pod doesn't
	// reset state, and re-restore requires manually deleting the file
	// from a debug pod.
	var initContainers []corev1.Container
	if vc.Spec.RestoreFrom != nil && vc.Spec.RestoreFrom.S3 != nil {
		initContainers = append(initContainers, buildRestoreInitContainer(vc))
	}
	configInitMounts := []corev1.VolumeMount{
		{Name: configVolumeName, MountPath: configMountPath, ReadOnly: true},
		{Name: dataVolumeName, MountPath: dataMountPath},
	}
	// S4: config-init builds the combined CA bundle, so it needs to read both the
	// local cluster CA (TLS Secret) and the source cluster CA (source-ca Secret).
	if sourceCAMergeEnabled(vc) {
		configInitMounts = append(configInitMounts,
			corev1.VolumeMount{Name: tlsVolumeName, MountPath: tlsMountPath, ReadOnly: true},
			corev1.VolumeMount{Name: sourceCAVolumeName, MountPath: sourceCAMountPath, ReadOnly: true},
		)
	}
	// Sentinel: config-init asks the Sentinels for the current primary, over TLS
	// when it is on.
	if vc.Spec.Topology == cachev1beta1.TopologySentinel && tlsEnabled(vc) && !sourceCAMergeEnabled(vc) {
		configInitMounts = append(configInitMounts,
			corev1.VolumeMount{Name: tlsVolumeName, MountPath: tlsMountPath, ReadOnly: true})
	}
	initContainers = append(initContainers, corev1.Container{
		Name:            "config-init",
		Image:           vc.Spec.Image,
		ImagePullPolicy: vc.Spec.ImagePullPolicy,
		Command:         []string{shellCmd, "-c", renderInitScript(vc)},
		Env:             configInitEnv,
		VolumeMounts:    configInitMounts,
	})

	valkeyCommand := []string{"valkey-server"}
	valkeyArgs := []string{dataMountPath + "/runtime.conf"}
	valkeyEnv := envVars
	// The server and Sentinel primary guard need the cluster password at
	// startup. Readiness uses the independent INFO credential.
	if vc.Spec.AuthEnabled() {
		valkeyEnv = append(append([]corev1.EnvVar(nil), envVars...), corev1.EnvVar{
			Name:      envValkeyPassword,
			ValueFrom: secretRef(authSecretName(vc), secretKeyPassword),
		}, internalAuthPasswordEnv(vc))
	}
	if sentinelPrimaryGuardActive(vc) || vc.Spec.AuthEnabled() {
		start := "exec valkey-server " + dataMountPath + "/runtime.conf"
		if sentinelPrimaryGuardActive(vc) {
			start = renderSentinelPrimaryGuard(vc)
		}
		if vc.Spec.AuthEnabled() {
			start = refreshRuntimeAuth(false) + start
		}
		valkeyCommand = []string{shellCmd, "-c", start}
		valkeyArgs = nil
	}
	valkeyContainer := corev1.Container{
		Name:            appValkey,
		Image:           vc.Spec.Image,
		ImagePullPolicy: vc.Spec.ImagePullPolicy,
		Command:         valkeyCommand,
		Args:            valkeyArgs,
		Env:             valkeyEnv,
		Ports:           containerPorts,
		Resources:       vc.Spec.Resources,
		VolumeMounts: []corev1.VolumeMount{
			{Name: configVolumeName, MountPath: configMountPath, ReadOnly: true},
			{Name: dataVolumeName, MountPath: dataMountPath},
		},
		ReadinessProbe: dataReadinessProbe(vc, port),
		LivenessProbe:  valkeyProbe(vc, port, 15, 20),
	}
	if tlsEnabled(vc) {
		valkeyContainer.VolumeMounts = append(valkeyContainer.VolumeMounts, corev1.VolumeMount{
			Name: tlsVolumeName, MountPath: tlsMountPath, ReadOnly: true,
		})
	}

	containers := []corev1.Container{valkeyContainer}
	if metricsEnabled(vc) {
		containers = append(containers, buildExporter(vc))
	}
	applyContainerSecurityContext(containerSecurityContext(vc), initContainers, containers)

	volumes := []corev1.Volume{
		{
			Name: configVolumeName,
			VolumeSource: corev1.VolumeSource{
				ConfigMap: &corev1.ConfigMapVolumeSource{
					LocalObjectReference: corev1.LocalObjectReference{Name: configMapName(vc)},
					Items: []corev1.KeyToPath{
						{Key: valkeyConfFile, Path: valkeyConfFile},
					},
				},
			},
		},
	}
	if tlsEnabled(vc) {
		volumes = append(volumes, corev1.Volume{
			Name: tlsVolumeName,
			VolumeSource: corev1.VolumeSource{
				Secret: &corev1.SecretVolumeSource{SecretName: tlsSecretName(vc)},
			},
		})
	}
	// S4: project the source cluster's CA Secret to a fixed file name
	// (<mount>/ca.crt) regardless of the configured key, so the init script's
	// merge command stays static.
	if sourceCAMergeEnabled(vc) {
		key := vc.Spec.ReplicateFrom.CASecret.Key
		if key == "" {
			key = secretKeyTLSCACert
		}
		volumes = append(volumes, corev1.Volume{
			Name: sourceCAVolumeName,
			VolumeSource: corev1.VolumeSource{
				Secret: &corev1.SecretVolumeSource{
					SecretName: vc.Spec.ReplicateFrom.CASecret.Name,
					Items:      []corev1.KeyToPath{{Key: key, Path: secretKeyTLSCACert}},
				},
			},
		})
	}

	affinity := vc.Spec.Affinity
	if affinity == nil {
		affinity = defaultAntiAffinity(vc)
	}

	tsc := vc.Spec.TopologySpreadConstraints
	if len(tsc) == 0 {
		tsc = defaultTopologySpread(vc)
	}

	// Data dir: PVC by default. With storage.medium=Memory (Cache-only) it's a
	// tmpfs emptyDir instead — RAM-backed, so it counts against the pod memory
	// limit, NOT ephemeral-storage, and therefore does NOT trip the nodefs
	// eviction that makes plain disk-backed emptyDir unsafe. No PVC means
	// no StorageClass dependency, no PV-bind latency, no orphaned volumes on scale
	// — at the cost of data NOT surviving a pod restart (fine for Cache).
	var pvcs []corev1.PersistentVolumeClaim
	if usesMemoryStorage(vc) {
		volumes = append(volumes, corev1.Volume{
			Name: dataVolumeName,
			VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{
				Medium:    corev1.StorageMediumMemory,
				SizeLimit: memoryDataSizeLimit(vc),
			}},
		})
	} else {
		pvcs = []corev1.PersistentVolumeClaim{buildDataPVC(vc)}
	}

	return &appsv1.StatefulSet{
		ObjectMeta: metav1.ObjectMeta{
			Name:      statefulSetName(vc),
			Namespace: vc.Namespace,
			Labels:    labels,
		},
		Spec: appsv1.StatefulSetSpec{
			Replicas:    &replicas,
			ServiceName: headlessServiceName(vc),
			// Parallel pod management: with OrderedReady a single Pending pod
			// (e.g. its PVC stuck on a cordoned node) blocks every later pod and
			// all rolling updates / scale-ups for the whole set. Valkey tolerates
			// parallel start — replicas issue `replicaof pod-0` with retry, Cluster
			// pods are independent until bootstrap, Sentinels self-discover — so we
			// don't need strict ordinal ordering. (Immutable on existing STS;
			// pre-existing clusters keep OrderedReady until recreated.)
			PodManagementPolicy: appsv1.ParallelPodManagement,
			// UpdateStrategy: by default RollingUpdate (the STS controller bounces
			// pods on a template change). With proactive rolling restart (ADR 0004)
			// opted in we switch to OnDelete so the operator owns the rollout —
			// rolling replicas first and promoting a fresh replica BEFORE deleting
			// the old primary pod (see rollout.go), shrinking the config-rollout
			// unavailability window from the reactive ~15-20s to ~0.
			UpdateStrategy: updateStrategyFor(proactive),
			Selector:       &metav1.LabelSelector{MatchLabels: labels},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: podLabelsFor(vc, labels), Annotations: podAnnotations},
				Spec: corev1.PodSpec{
					InitContainers:                initContainers,
					Containers:                    containers,
					Volumes:                       volumes,
					NodeSelector:                  vc.Spec.NodeSelector,
					Tolerations:                   vc.Spec.Tolerations,
					Affinity:                      affinity,
					TopologySpreadConstraints:     tsc,
					ImagePullSecrets:              vc.Spec.ImagePullSecrets,
					SecurityContext:               podSecurityContext(vc),
					TerminationGracePeriodSeconds: clusterShutdownGracePeriod(vc),
				},
			},
			VolumeClaimTemplates: pvcs,
		},
	}
}

func buildPDB(vc *cachev1beta1.ValkeyCluster) *policyv1.PodDisruptionBudget {
	maxU := intstr.FromInt(1)
	pdb := &policyv1.PodDisruptionBudget{
		ObjectMeta: metav1.ObjectMeta{
			Name:      vc.Name + "-pdb",
			Namespace: vc.Namespace,
			Labels:    labelsFor(vc),
		},
		Spec: policyv1.PodDisruptionBudgetSpec{
			Selector:       &metav1.LabelSelector{MatchLabels: labelsFor(vc)},
			MaxUnavailable: &maxU,
		},
	}
	if names := sentinelPodNames(vc); vc.Spec.Topology == cachev1beta1.TopologySentinel && len(names) > 0 {
		// The Sentinel pods carry the same labels as the data pods (and the
		// StatefulSet selectors are immutable), so leave them out by pod name.
		// They get their own budget from buildSentinelPDB.
		pdb.Spec.Selector.MatchExpressions = []metav1.LabelSelectorRequirement{{
			Key: appsv1.StatefulSetPodNameLabel, Operator: metav1.LabelSelectorOpNotIn, Values: names,
		}}
	}
	if spec := vc.Spec.PodDisruptionBudget; spec != nil {
		if spec.MinAvailable != nil {
			pdb.Spec.MinAvailable = spec.MinAvailable
			pdb.Spec.MaxUnavailable = nil
		} else if spec.MaxUnavailable != nil {
			pdb.Spec.MaxUnavailable = spec.MaxUnavailable
		}
	}
	return pdb
}

func pdbEnabled(vc *cachev1beta1.ValkeyCluster) bool {
	if vc.Spec.PodDisruptionBudget == nil {
		return vc.Spec.Replicas > 1
	}
	return ptr.Deref(vc.Spec.PodDisruptionBudget.Enabled, true)
}

// peerPorts are the ports Valkey pods use to reach each other: the data port
// (or the TLS port), the cluster bus in the Cluster topology, and the Sentinel
// port in the Sentinel topology. The egress peer rule opens them; on the
// ingress side the cluster's pods get the same ports from the allowFrom rule
// and the cluster bus rule.
func peerPorts(vc *cachev1beta1.ValkeyCluster) []networkingv1.NetworkPolicyPort {
	proto := corev1.ProtocolTCP
	port := intstr.FromInt32(valkeyClientPort(vc))
	ports := []networkingv1.NetworkPolicyPort{{Protocol: &proto, Port: &port}}
	if vc.Spec.Topology == cachev1beta1.TopologyCluster {
		bp := intstr.FromInt32(clusterBusPort)
		ports = append(ports, networkingv1.NetworkPolicyPort{Protocol: &proto, Port: &bp})
	}
	if vc.Spec.Topology == cachev1beta1.TopologySentinel {
		sp := intstr.FromInt32(sentinelListenPort(vc))
		ports = append(ports, networkingv1.NetworkPolicyPort{Protocol: &proto, Port: &sp})
	}
	return ports
}

func buildNetworkPolicy(vc *cachev1beta1.ValkeyCluster) *networkingv1.NetworkPolicy {
	ports := []networkingv1.NetworkPolicyPort{}
	proto := corev1.ProtocolTCP
	port := intstr.FromInt32(valkeyClientPort(vc))
	ports = append(ports, networkingv1.NetworkPolicyPort{Protocol: &proto, Port: &port})
	// With metricsFrom set, the exporter port gets its own rule below, so the
	// allowFrom peers (clients) no longer reach it.
	var metricsFrom []networkingv1.NetworkPolicyPeer
	if vc.Spec.NetworkPolicy != nil {
		metricsFrom = vc.Spec.NetworkPolicy.MetricsFrom
	}
	mp := intstr.FromInt32(exporterPort)
	metricsPorts := []networkingv1.NetworkPolicyPort{{Protocol: &proto, Port: &mp}}
	if metricsEnabled(vc) && len(metricsFrom) == 0 {
		ports = append(ports, metricsPorts...)
	}
	if vc.Spec.Topology == cachev1beta1.TopologySentinel {
		// The Sentinel pods share the data pods' labels, so this policy isolates
		// them too: without their port, clients and new Sentinel-to-Sentinel
		// connections are refused.
		sp := intstr.FromInt32(sentinelListenPort(vc))
		ports = append(ports, networkingv1.NetworkPolicyPort{Protocol: &proto, Port: &sp})
	}

	peers := []networkingv1.NetworkPolicyPeer{}
	if vc.Spec.NetworkPolicy != nil && len(vc.Spec.NetworkPolicy.AllowFrom) > 0 {
		peers = vc.Spec.NetworkPolicy.AllowFrom
	} else {
		// Same-namespace peers by default (default-deny + scoped allow).
		peers = append(peers, networkingv1.NetworkPolicyPeer{
			PodSelector: &metav1.LabelSelector{},
		})
	}
	// Always allow Valkey-to-Valkey for replication and gossip.
	self := networkingv1.NetworkPolicyPeer{
		PodSelector: &metav1.LabelSelector{MatchLabels: labelsFor(vc)},
	}
	peers = append(peers, self)

	ingress := []networkingv1.NetworkPolicyIngressRule{{From: peers, Ports: ports}}
	if vc.Spec.Topology == cachev1beta1.TopologyCluster {
		// The cluster bus (gossip, failover votes, CLUSTER MEET) runs between the
		// nodes only, so it gets its own rule open to this cluster's pods.
		bp := intstr.FromInt32(clusterBusPort)
		ingress = append(ingress, networkingv1.NetworkPolicyIngressRule{
			From:  []networkingv1.NetworkPolicyPeer{self},
			Ports: []networkingv1.NetworkPolicyPort{{Protocol: &proto, Port: &bp}},
		})
	}
	if metricsEnabled(vc) && len(metricsFrom) > 0 {
		ingress = append(ingress, networkingv1.NetworkPolicyIngressRule{From: metricsFrom, Ports: metricsPorts})
	}

	policyTypes := []networkingv1.PolicyType{networkingv1.PolicyTypeIngress}
	egress := buildNetworkPolicyEgress(vc, self)
	if egress != nil {
		policyTypes = append(policyTypes, networkingv1.PolicyTypeEgress)
	}

	return &networkingv1.NetworkPolicy{
		ObjectMeta: metav1.ObjectMeta{
			Name:      vc.Name + "-allow",
			Namespace: vc.Namespace,
			Labels:    labelsFor(vc),
		},
		Spec: networkingv1.NetworkPolicySpec{
			PodSelector: metav1.LabelSelector{MatchLabels: labelsFor(vc)},
			PolicyTypes: policyTypes,
			Ingress:     ingress,
			Egress:      egress,
		},
	}
}

// buildNetworkPolicyEgress returns the egress rules, or nil when egress is
// off: DNS, the cluster's own pods on peerPorts, then egress.extra.
func buildNetworkPolicyEgress(vc *cachev1beta1.ValkeyCluster, self networkingv1.NetworkPolicyPeer) []networkingv1.NetworkPolicyEgressRule {
	if vc.Spec.NetworkPolicy == nil || vc.Spec.NetworkPolicy.Egress == nil || !vc.Spec.NetworkPolicy.Egress.Enabled {
		return nil
	}
	e := vc.Spec.NetworkPolicy.Egress
	dns := e.DNS
	if len(dns) == 0 {
		dns = []networkingv1.NetworkPolicyPeer{{
			NamespaceSelector: &metav1.LabelSelector{
				MatchLabels: map[string]string{corev1.LabelMetadataName: metav1.NamespaceSystem},
			},
			PodSelector: &metav1.LabelSelector{MatchLabels: map[string]string{"k8s-app": "kube-dns"}},
		}}
	}
	tcp, udp := corev1.ProtocolTCP, corev1.ProtocolUDP
	dnsPort := intstr.FromInt32(53)
	egress := make([]networkingv1.NetworkPolicyEgressRule, 0, 2+len(e.Extra))
	egress = append(egress,
		networkingv1.NetworkPolicyEgressRule{To: dns, Ports: []networkingv1.NetworkPolicyPort{
			{Protocol: &udp, Port: &dnsPort},
			{Protocol: &tcp, Port: &dnsPort},
		}},
		networkingv1.NetworkPolicyEgressRule{To: []networkingv1.NetworkPolicyPeer{self}, Ports: peerPorts(vc)},
	)
	for _, r := range e.Extra {
		egress = append(egress, withDefaultProtocol(r))
	}
	return egress
}

// withDefaultProtocol copies an egress.extra rule with TCP on the ports that
// leave the protocol out. The API server defaults it to TCP, and
// ensureNetworkPolicy compares the spec exactly, so a rule left as written
// would be rewritten on every reconcile.
func withDefaultProtocol(r networkingv1.NetworkPolicyEgressRule) networkingv1.NetworkPolicyEgressRule {
	out := *r.DeepCopy()
	for i := range out.Ports {
		if out.Ports[i].Protocol == nil {
			tcp := corev1.ProtocolTCP
			out.Ports[i].Protocol = &tcp
		}
	}
	return out
}

func networkPolicyEnabled(vc *cachev1beta1.ValkeyCluster) bool {
	return vc.Spec.NetworkPolicy != nil && vc.Spec.NetworkPolicy.Enabled
}

// buildRestoreInitContainer renders an aws-cli init container that downloads
// the configured S3 object onto the data PVC if /data/dump.rdb is missing.
// Valkey's normal startup will load the RDB on first run; after that
// dump.rdb is rewritten by RDB/AOF as usual, so the init is a no-op on
// subsequent restarts unless the file is removed by an operator.
func buildRestoreInitContainer(vc *cachev1beta1.ValkeyCluster) corev1.Container {
	r := vc.Spec.RestoreFrom
	image := r.AWSCLIImage
	if image == "" {
		image = defaultAWSCLIImage
	}
	endpointFlag := ""
	if r.S3.Endpoint != "" {
		endpointFlag = s3EndpointURLFlag
	}
	var script string
	if vc.Spec.Topology == cachev1beta1.TopologyCluster {
		// Cluster restore is per-shard: each master ordinal (0..shards-1) pulls
		// its own snapshot. SourceKey must contain a `{shard}` placeholder, which
		// we replace with the pod ordinal (derived from $HOSTNAME). Replica
		// ordinals (>= shards) skip the download — they resync from their master
		// once the cluster is (manually) assembled. See docs/runbook.md.
		shards := int32(0)
		if vc.Spec.Shards != nil {
			shards = *vc.Spec.Shards
		}
		script = fmt.Sprintf(`set -eu
if [ -f %[1]s/dump.rdb ]; then
  echo "dump.rdb already present; skipping restore"
  exit 0
fi
ORD="${HOSTNAME##*-}"
if [ "$ORD" -ge %[5]d ]; then
  echo "ordinal $ORD is a replica (>= %[5]d shards); skipping restore, will resync from master"
  exit 0
fi
KEY=$(echo "%[3]s" | sed "s/{shard}/$ORD/g")
echo "restoring shard $ORD from s3://%[2]s/$KEY"
aws s3 cp "s3://%[2]s/$KEY" %[1]s/dump.rdb%[4]s
echo "restore done: $(stat -c %%s %[1]s/dump.rdb 2>/dev/null || wc -c <%[1]s/dump.rdb) bytes"
`, dataMountPath, r.S3.Bucket, r.SourceKey, endpointFlag, shards)
	} else {
		script = fmt.Sprintf(`set -eu
if [ -f %[1]s/dump.rdb ]; then
  echo "dump.rdb already present; skipping restore"
  exit 0
fi
echo "restoring from s3://%[2]s/%[3]s"
aws s3 cp s3://%[2]s/%[3]s %[1]s/dump.rdb%[4]s
echo "restore done: $(stat -c %%s %[1]s/dump.rdb 2>/dev/null || wc -c <%[1]s/dump.rdb) bytes"
`, dataMountPath, r.S3.Bucket, r.SourceKey, endpointFlag)
	}

	env := []corev1.EnvVar{
		{
			Name: envAWSAccessKey,
			ValueFrom: &corev1.EnvVarSource{
				SecretKeyRef: &corev1.SecretKeySelector{
					LocalObjectReference: corev1.LocalObjectReference{Name: r.S3.CredentialsSecret},
					Key:                  envAWSAccessKey,
				},
			},
		},
		{
			Name: envAWSSecretKey,
			ValueFrom: &corev1.EnvVarSource{
				SecretKeyRef: &corev1.SecretKeySelector{
					LocalObjectReference: corev1.LocalObjectReference{Name: r.S3.CredentialsSecret},
					Key:                  envAWSSecretKey,
				},
			},
		},
		{Name: envAWSDefaultRegion, Value: r.S3.Region},
	}
	if r.S3.Endpoint != "" {
		env = append(env, corev1.EnvVar{Name: envS3EndpointURL, Value: r.S3.Endpoint})
	}
	return corev1.Container{
		Name:    "restore",
		Image:   image,
		Command: []string{shellCmd, "-c", script},
		Env:     env,
		VolumeMounts: []corev1.VolumeMount{
			{Name: dataVolumeName, MountPath: dataMountPath},
		},
	}
}

func defaultTopologySpread(vc *cachev1beta1.ValkeyCluster) []corev1.TopologySpreadConstraint {
	sel := &metav1.LabelSelector{MatchLabels: map[string]string{instanceLabel: vc.Name}}
	return []corev1.TopologySpreadConstraint{
		{
			MaxSkew:           1,
			TopologyKey:       "topology.kubernetes.io/zone",
			WhenUnsatisfiable: corev1.ScheduleAnyway,
			LabelSelector:     sel,
		},
	}
}

func buildExporter(vc *cachev1beta1.ValkeyCluster) corev1.Container {
	return exporterContainer(vc, valkeyClientPort(vc), metricsPortName)
}

// buildSentinelExporter is the exporter sidecar of a Sentinel pod
// (spec.metrics.sentinel). redis_exporter detects a Sentinel from its INFO and
// exports the redis_sentinel_* metrics. The data pods and the Sentinel pods
// share their labels, so its port is not named metricsPortName: the client
// Service targets that name and would route to the Sentinel pods too.
func buildSentinelExporter(vc *cachev1beta1.ValkeyCluster) corev1.Container {
	c := exporterContainer(vc, sentinelListenPort(vc), sentinelExporterPortName)
	c.SecurityContext = containerSecurityContext(vc)
	return c
}

// exporterContainer is a redis_exporter sidecar scraping the local listener on
// port, its own port named portName.
func exporterContainer(vc *cachev1beta1.ValkeyCluster, port int32, portName string) corev1.Container {
	image := vc.Spec.Metrics.Image
	if image == "" {
		image = "oliver006/redis_exporter:v1.62.0"
	}
	scheme := "redis"
	if tlsEnabled(vc) {
		scheme = "rediss"
	}
	env := []corev1.EnvVar{
		{Name: "REDIS_ADDR", Value: fmt.Sprintf("%s://localhost:%d", scheme, port)},
	}
	if tlsEnabled(vc) {
		// The exporter scrapes the Valkey listener over TLS (plaintext is
		// disabled when TLS is on). The server presents a cert-manager
		// self-signed cert; since the exporter talks to localhost inside the
		// same pod, skip verification rather than mounting the CA bundle.
		// Without this the exporter cannot connect and every redis_* series
		// disappears — silently breaking all data-plane alerts on TLS clusters.
		env = append(env, corev1.EnvVar{Name: "REDIS_EXPORTER_SKIP_TLS_VERIFICATION", Value: valueTrue})
	}
	if vc.Spec.AuthEnabled() {
		env = append(env,
			// CONFIG GET can return credentials, including requirepass.
			corev1.EnvVar{Name: "REDIS_EXPORTER_CONFIG_COMMAND", Value: "-"},
			corev1.EnvVar{Name: "REDIS_USER", Value: exporterACLUser},
			corev1.EnvVar{Name: "REDIS_PASSWORD", ValueFrom: secretRef(internalAuthSecretName(vc), secretKeyPassword)},
		)
	}
	return corev1.Container{
		Name:            metricsPortName,
		Image:           image,
		ImagePullPolicy: vc.Spec.Metrics.ImagePullPolicy,
		Env:             env,
		Ports:           []corev1.ContainerPort{{Name: portName, ContainerPort: exporterPort}},
		Resources:       vc.Spec.Metrics.Resources,
	}
}

// usesMemoryStorage reports whether the data dir is a tmpfs emptyDir (RAM)
// rather than a PVC (storage.medium=Memory; Cache-only ephemeral data).
func usesMemoryStorage(vc *cachev1beta1.ValkeyCluster) bool {
	return vc.Spec.Storage != nil && vc.Spec.Storage.Medium == "Memory"
}

// memoryDataSizeLimit bounds the tmpfs data dir. The data dir is near-empty for
// Cache (persistence directives off), so this is a guard rail, not a sizing knob;
// it caps how much RAM the tmpfs may consume before writes fail. Uses
// storage.size when set, else the small Cache default.
func memoryDataSizeLimit(vc *cachev1beta1.ValkeyCluster) *resource.Quantity {
	size := resource.MustParse(defaultCacheDataSize)
	if vc.Spec.Storage != nil && !vc.Spec.Storage.Size.IsZero() {
		size = vc.Spec.Storage.Size
	}
	return &size
}

func buildDataPVC(vc *cachev1beta1.ValkeyCluster) corev1.PersistentVolumeClaim {
	// Default size depends on profile: Cache needs only a small PVC (no persistence
	// writes to disk, but we still want a real volume to avoid ephemeral eviction).
	defSize := defaultDataSize
	if vc.Spec.Profile == cachev1beta1.ProfileCache {
		defSize = defaultCacheDataSize
	}
	size := resource.MustParse(defSize)
	var scName *string
	if vc.Spec.Storage != nil {
		if !vc.Spec.Storage.Size.IsZero() {
			size = vc.Spec.Storage.Size
		}
		scName = vc.Spec.Storage.StorageClassName
	}
	return corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Name: dataVolumeName, Labels: labelsFor(vc)},
		Spec: corev1.PersistentVolumeClaimSpec{
			AccessModes:      []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
			StorageClassName: scName,
			Resources: corev1.VolumeResourceRequirements{
				Requests: corev1.ResourceList{corev1.ResourceStorage: size},
			},
		},
	}
}

func defaultAntiAffinity(vc *cachev1beta1.ValkeyCluster) *corev1.Affinity {
	return &corev1.Affinity{
		PodAntiAffinity: &corev1.PodAntiAffinity{
			PreferredDuringSchedulingIgnoredDuringExecution: []corev1.WeightedPodAffinityTerm{{
				Weight: 100,
				PodAffinityTerm: corev1.PodAffinityTerm{
					TopologyKey: topologyKeyHostname,
					LabelSelector: &metav1.LabelSelector{
						MatchLabels: map[string]string{instanceLabel: vc.Name},
					},
				},
			}},
		},
	}
}

// dataReadinessProbe keeps a data pod not Ready while it does not hold the data
// yet: while it loads an RDB (loading:1, from disk or from a full resync), while
// a replica receives one from its primary (master_sync_in_progress:1), and while
// a replica has never reached its primary since it started.
// A TCP check passes as soon as the port opens, so a rolling update could move
// on and restart the primary while the replica to promote is still loading.
// master_link_status is left out on purpose: during a failover every replica
// has its link down at once. A successful probe requires an authenticated
// INFO reply so it can distinguish a serving node from a loading replica.
func dataReadinessProbe(vc *cachev1beta1.ValkeyCluster, port int32) *corev1.Probe {
	cli := "valkey-cli -p " + strconv.Itoa(int(port))
	if tlsEnabled(vc) {
		cli += " --tls --insecure --cert " + tlsMountPath + "/" + secretKeyTLSCert + " --key " + tlsMountPath + "/" + secretKeyTLSKey
	}
	script := ""
	if vc.Spec.AuthEnabled() {
		// This credential stays valid even before the kubelet observes a
		// rotation of the cluster password Secret.
		script = "export REDISCLI_AUTH=\"$WELLCAKE_INTERNAL_PASSWORD\"\n"
		cli += " --user " + exporterACLUser
	}
	script += "out=$(" + cli + " INFO persistence replication) || exit 1\n" +
		"out=$(printf '%s\\n' \"$out\" | tr -d '\\r')\n" +
		"printf '%s\\n' \"$out\" | grep -q '^loading:0$' || exit 1\n" +
		"printf '%s\\n' \"$out\" | grep -q '^master_sync_in_progress:1$' && exit 1\n" +
		// A replica whose link has been down since it started never synced.
		"printf '%s\\n' \"$out\" | grep -q '^master_link_status:down$' && printf '%s\\n' \"$out\" | grep -q '^master_link_down_since_seconds:-1$' && exit 1\n" +
		"exit 0"
	return &corev1.Probe{
		ProbeHandler:        corev1.ProbeHandler{Exec: &corev1.ExecAction{Command: []string{shellCmd, "-c", script}}},
		InitialDelaySeconds: 5,
		PeriodSeconds:       5,
		TimeoutSeconds:      3,
		FailureThreshold:    5,
	}
}

func valkeyProbe(vc *cachev1beta1.ValkeyCluster, port, initial, period int32) *corev1.Probe {
	handler := corev1.ProbeHandler{
		TCPSocket: &corev1.TCPSocketAction{Port: intstr.FromInt32(port)},
	}
	// A TCP probe on a TLS port makes Valkey log a failed handshake on every
	// check. PING over TLS instead. --insecure keeps the probe about the server
	// being up: an expired certificate must not restart every pod at once.
	// valkey-cli exits 0 on an error reply (NOAUTH, LOADING), so no password is
	// needed. The cert and key answer a mutual-TLS client certificate request.
	if tlsEnabled(vc) {
		handler = corev1.ProbeHandler{Exec: &corev1.ExecAction{Command: []string{
			"valkey-cli", "-p", strconv.Itoa(int(port)),
			"--tls", "--insecure",
			"--cert", tlsMountPath + "/" + secretKeyTLSCert,
			"--key", tlsMountPath + "/" + secretKeyTLSKey,
			"PING",
		}}}
	}
	return &corev1.Probe{
		ProbeHandler:        handler,
		InitialDelaySeconds: initial,
		PeriodSeconds:       period,
		TimeoutSeconds:      3,
		FailureThreshold:    5,
	}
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
