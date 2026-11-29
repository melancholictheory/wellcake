/*
Copyright 2026 The Wellcake Authors.
*/

package controller

import (
	"fmt"
	"sort"
	"strconv"
	"strings"

	cachev1beta1 "github.com/melancholictheory/wellcake/api/v1beta1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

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
