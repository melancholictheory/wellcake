# Changelog

All notable changes to this project are documented here. The format is based on
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and the project aims to
follow [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Fixed

- The data PodDisruptionBudget now only selects StatefulSet pods
  (`statefulset.kubernetes.io/pod-name` must exist), so it no longer picks up
  the Job pods (backup, restore, Cluster bootstrap/scale/reshard) that carry
  the same labels as the data pods. Once a backup had run, the PDB failed to sync with `jobs.batch does not
  implement the scale subresource` and allowed no eviction, blocking node
  drains.

## [0.16.1]

### Changed

- Updated dependencies: `k8s.io/{api,apimachinery,client-go}` to `0.35.12`,
  `github.com/redis/go-redis/v9` to `9.24.1`, `github.com/onsi/ginkgo/v2` to
  `2.36.0`, and `github.com/onsi/gomega` to `1.45.0` (plus transitive Go
  module updates).

## [0.16.0]

### Fixed

- Cluster topology Jobs (`bootstrap`, `scaleup`, `scaledown`, `reshard`, and
  restore assembly) now mount `spec.auth.existingSecret` instead of always
  referencing the operator-generated password Secret.
- Cluster `reshard` Jobs, `ValkeyACL` synchronization, and Valkey telemetry
  collection now discover pods across per-shard StatefulSets when
  `spec.perShardWorkload: true` is enabled.
- Cluster hibernation (`valkey.wellcake.io/hibernate: "true"`) now scales all
  managed StatefulSets to zero, including per-shard and Sentinel StatefulSets.
- Sentinel reconciliation now sets the `Ready` condition and
  `status.internalEndpoint` consistently with the other topologies.
- Replication reconciliation now propagates `ensureBackupCronJob` errors
  instead of swallowing them.
- Updated the stale Cluster `restoreFrom` admission warning in the validating
  webhook.

### Changed

- Extracted the Valkey RESP/go-redis client and response parsers into
  `internal/valkey` and introduced a per-reconcile `clusterDialer` that loads
  mTLS client certificates once per reconcile instead of per pod, removing a
  redundant uncached Secret fetch from telemetry.
- Deduplicated Cluster one-shot Job builders, unified status condition patching
  in `internal/controller/status.go`, split monolithic `resources.go` and
  `sentinel.go` builders by domain, and centralized `valkey.wellcake.io/*`
  annotation/label constants in `api/v1beta1/annotations.go`.
- Removed global mutable telemetry and rollout timing state from the controller
  package, simplified `cmd/main.go`, and re-enabled the `dupl` linter for
  production code under `internal/`.
- Updated dependencies: `k8s.io/{api,apimachinery,client-go}` to `0.35.11`,
  `github.com/redis/go-redis/v9` to `9.24.0`, and `sigstore/cosign-installer`
  to `4.1.4`.

## [0.15.0]

### Fixed

- `spec.config.save` now replaces the snapshot schedule of the storage mode.
  `valkey.conf` adds up the `save` lines that follow the first one, so with
  `storage.mode` `rdb` or `both` the operator's `save 3600 1 300 100 60 10000`
  stayed active next to the configured one: `save: "900 1 300 10"` gave
  `3600 1 300 100 60 10000 900 1 300 10`. The operator no longer writes its own
  `save` line when `spec.config.save` contains a schedule. A blank value
  keeps the mode's schedule. Set `save: '""'` to turn snapshots off.
  Clusters can roll on upgrade if their rendered configuration changes.
- The operator no longer adds an error to the Valkey pods' `errorstat_ERR`
  each time it connects (every minute per pod on a healthy Sentinel cluster).
  go-redis sent `CLIENT MAINT_NOTIFICATIONS`, a Redis Cloud feature, on each
  RESP3 connection, and Valkey answered "unknown subcommand". The operator now
  turns it off.
- With `proactive-rollout`, the operator waits up to 2 minutes for a data PVC
  expansion it requested before starting another planned restart or primary
  handover. This reduces the chance of mounting a volume before the CSI driver
  has finished expanding it. Reactive failover stays enabled in Replication.

## [0.14.3]

### Added

- Set `valkey.wellcake.io/rollout-hold: "true"` on a cluster with
  `proactive-rollout` enabled to pause the rollout before its next pod restart
  or primary handover. Any pod already restarting can finish. Reactive failover
  remains active in Replication topology. This also pauses rollouts triggered
  by `valkey.wellcake.io/restart`. Remove the hold or set it to `false` to
  resume. During an operator upgrade, this lets you roll clusters one at a time.

## [0.14.2]

### Added

- In the Sentinel topology, `spec.metrics.sentinel` adds the exporter sidecar
  to the Sentinel pods (`redis_sentinel_*` metrics). Off by default, so the
  upgrade restarts nothing; turning it on rolls the Sentinel pods once. The
  valkey-cluster chart sets it from `metrics.sentinel`.

### Fixed

- In the Sentinel topology with persistence off, a new cluster no longer waits
  90 s for its primary. The Sentinels start out monitoring pod-0, so pod-0's
  primary guard took itself for a restarted primary and waited for a failover
  to a replica that holds the data. No failover can come while the Sentinels
  know no replica, so pod-0 now starts as the primary once all the Sentinels
  answer and none knows one. A restarted primary still waits: the Sentinels
  know its replicas. This also shortens a restore with `restoreFrom`.
- An empty `storage.size` now takes the profile default (Cache 1Gi, Durable
  10Gi). The CRD defaulted it to 10Gi as soon as a `storage` block was set, for
  example `storage.mode: none` from the chart, so a Cache cluster got 10Gi PVCs
  and a `medium: Memory` tmpfs was capped at 10Gi instead of 1Gi. Existing
  clusters keep their stored size and their PVCs.
- Turning `auth` off for a running cluster with replicas is now rejected too,
  like turning it on since #97 (#108). The data pods kept `requirepass` while
  the operator surveyed them without a password: the proactive rollout waited
  forever without a log line, the Sentinels kept refusing clients without the
  password, and the way back was rejected. Without `proactive-rollout` a
  restarted replica would come up without `masterauth` against a primary that
  still requires it. Create a new cluster without auth instead. Standalone
  clusters can still turn auth on and off.

- Valkey and Sentinel read their passwords from Secrets at startup. Upgrading
  rolls the data and Sentinel pods once to replace the old ConfigMaps.
  Subsequent operator-managed password rotations keep pods running, preserve
  authenticated readiness checks, and leave exporter credentials intact
  (#105, #117).
- The operator Helm chart configures the ServiceMonitor protocol, credentials,
  and RBAC together. Namespace-scoped releases opt into chart-managed
  cluster-level metrics RBAC with `metrics.allowClusterRBAC=true`. A custom
  serving certificate enables TLS verification by default (#111, #118).
- The manager limits workload informers to operator-managed resources and
  watches only Secret metadata. Named reads can recover unlabeled managed
  objects and repair labels without modifying the StatefulSet pod template
  (#112, #119).

## [0.14.1]

### Added

- The valkey-cluster chart sets `spec.restoreFrom` (`restoreFrom`), so a
  cluster deployed with the chart can be created from an S3 backup. It is off
  by default and renders nothing until `restoreFrom.enabled` is set.

### Fixed

- In the Sentinel topology, `valkey.wellcake.io/rotate-password` now rotates the
  Sentinels' password live too (#97). The rotation was applied to the data pods
  only: the Sentinels kept the old password until they restarted, lost the
  restarted data pods, and rejected clients using the new password. With
  `proactive-rollout` the rollout then deadlocked with clients cut off; without
  it both StatefulSets rolled at once and the cluster could lose all its data.
  The Sentinels now accept both passwords, switch `auth-pass` and
  `sentinel-pass`, then drop the old one, around the data pods' own passes.
  The password no longer counts in the Sentinels' config hash (unless the
  Secret is user-managed), so a rotation does not restart them; the data pods
  still roll once.
- Rollouts are safer when a replica cannot sync (#97):
  - a replica whose link to its primary has been down since it started is no
    longer Ready. It never synced and holds no data; a replica whose link drops
    after a sync, as in a failover, stays Ready;
  - the proactive handover no longer pauses the master's writes when a replica
    is not linked to it, so a stuck handover no longer costs writes on every
    retry;
  - without `proactive-rollout`, the Sentinel StatefulSet waits for the data
    StatefulSet to finish rolling before it rolls, so the two never restart at
    once.
- In the Sentinel topology, a data pod no longer starts as a second primary when
  the Sentinels answer but reject its password (#99). Its init took "no answer"
  for a first bootstrap, so pod-0 started as the primary with whatever was on
  its volume, next to the real one. It now fails and retries until a Sentinel
  accepts the password; the primary guard does the same. The proactive rollout
  also waits when more than one data pod reports `role:master` instead of
  picking one and rolling the other as a stale replica.
- Turning `auth` on for a running cluster with replicas is now rejected (#97).
  Each replica restarted with a password its primary did not have yet, never
  synced, and still turned Ready, so a rollout could promote an empty replica
  and lose all the data. Create a new cluster with auth enabled instead.
  Standalone clusters, which have no replicas, can still turn auth on.
- `v1alpha1` now has the same schema as `v1beta1` (#99). Five fields existed
  only in `v1beta1`: `spec.storage.medium`, `status.lastPasswordRotationToken`,
  `status.lastTLSCertFingerprint`, `status.primaryDownSince` and
  `status.quorumDownSince`, and so did the CEL rules on `storage.mode` and
  `storage.medium`. There is no
  conversion webhook, so any write through `v1alpha1` (the valkey-cluster chart
  renders `v1alpha1`) pruned these fields: a `helm upgrade` cleared the
  password rotation token and the operator ran the same rotation again. A test
  now fails when the two versions of a generated CRD differ.
- A cluster created with `valkey.wellcake.io/rotate-password` already set now
  comes up. The rotation ran before the StatefulSet was created, failed because
  no pod existed yet, and the reconcile never got further. The rotation now
  waits until every data pod is Ready.

## [0.14.0]

### Added

- `spec.podLabels` on `ValkeyCluster` (v1beta1 and v1alpha1) adds labels to
  every pod the operator creates: the Valkey and Sentinel StatefulSets
  (including per-shard ones), the backup CronJob, and the restore and cluster
  bootstrap/scale/reshard Jobs. It is meant for label-based network policies
  or firewalls, for example to let the backup and `restoreFrom` pods reach the
  bucket. Keys under the operator's prefixes (`valkey.wellcake.io/`,
  `cache.wellcake.io/`, `app.kubernetes.io/`) are rejected, so a user label
  cannot collide with a label the selectors and Services rely on. Leaving it
  unset changes nothing, so upgrading the operator does not restart existing
  clusters. The `valkey-cluster` chart exposes it as `podLabels`.

### Changed

- Build: `k8s.io/api`, `k8s.io/apimachinery` and `k8s.io/client-go` 0.35.10.

## [0.13.1]

### Fixed

- The proactive rollout of the Sentinel topology no longer loses writes when it
  hands the master over. It ran `SENTINEL FAILOVER` while the master kept
  taking writes: the Sentinels promoted a replica that could lack the last
  ones, and the old master took more until they demoted it, 10 to 14s later.
  The operator now pauses the master's writes (`CLIENT PAUSE ... WRITE`, 15s at
  most), waits for every replica to reach its offset, runs `SENTINEL FAILOVER`,
  points the old master at the replica the Sentinels promoted, and lifts the
  pause. The held writes fail with `READONLY` and the clients move to the new
  master; a client sees a few seconds of latency instead of lost writes. If
  the replicas do not catch up within 5s, the pause is lifted and the handover
  retried on the next pass.
- In the Sentinel topology, the Sentinel StatefulSet now follows the
  `valkey.wellcake.io/proactive-rollout` annotation when it is set or removed
  on an existing cluster. Its update strategy was only applied when the
  StatefulSet was created, so a cluster opted in afterwards kept the Sentinels
  on `RollingUpdate`: a change of their pod template was rolled by both the
  StatefulSet controller and the operator. The data StatefulSet already
  followed the annotation.

## [0.13.0]

### Added

- `spec.networkPolicy.egress` on `ValkeyCluster` (v1beta1 and v1alpha1) adds
  egress rules to the generated NetworkPolicy (#74), for namespaces with a
  default-deny egress policy. With `enabled: true`, the pods may reach DNS
  (`egress.dns`, by default the kube-dns pods in `kube-system` on UDP and TCP
  53) and each other on the ports the ingress side opens between them (the
  data or TLS port, the cluster bus, the Sentinel port), and nothing else
  unless listed in `egress.extra`, appended as is. It is opt-in: the backup
  upload, `restoreFrom` and `replicateFrom` need `extra` rules. The
  valkey-cluster chart exposes it as `networkPolicy.egress`.
- The valkey-cluster chart sets annotations on the `ValkeyCluster` resource
  (`annotations`), so the operator's annotations can come from the chart
  values: `valkey.wellcake.io/proactive-rollout`, the request annotations
  (`restart`, `rotate-password`, `failover`, `reshard`), each acted on once per
  new value, and `valkey.wellcake.io/accept-replication-durability-risk`,
  without which the webhook rejects a new cluster with `profile: Durable` on
  the Replication topology.

### Fixed

- A data pod is no longer Ready while it does not hold the data yet (#88).
  The readiness probe was a TCP check (a `PING` with TLS), so a replica turned
  Ready as soon as its port opened, before its full resync was done. A rolling
  update could then restart the primary while the replica to promote was still
  loading, leaving the cluster without a primary until the resync ended. The
  readiness probe now runs `valkey-cli INFO persistence replication` and fails
  while the pod loads an RDB (`loading:1`) or receives one from its primary
  (`master_sync_in_progress:1`). `master_link_status` is left out, since every
  replica has its link down during a failover. The liveness probe and the
  Sentinel probes are unchanged. The data pods restart once on upgrade.
- In the Sentinel topology the Sentinel pods ignored `spec.nodeSelector`,
  `spec.tolerations`, `spec.affinity` and `spec.imagePullPolicy`. On nodes
  reserved with a taint, the data pods were scheduled there and the Sentinels
  were left Pending or placed elsewhere. The Sentinel pods now take the node
  selector and the tolerations, the node affinity of `spec.affinity` on top of
  the default pod anti-affinity, and the image pull policy on the Sentinel and
  `sentinel-init` containers. The pod (anti-)affinity terms of `spec.affinity`
  and `spec.topologySpreadConstraints` still only apply to the data pods: their
  label selectors target the data pods. Upgrading changes the Sentinel pod
  template (the pull policy is always set), so the Sentinel pods restart once,
  one at a time.

## [0.12.3]

### Added

- `spec.networkPolicy.metricsFrom` on `ValkeyCluster` (v1beta1 and v1alpha1)
  lists the peers allowed to reach the metrics exporter port (#74). When set,
  that port gets its own ingress rule open to these peers only, and the
  `allowFrom` peers (the clients) no longer reach it. Left empty, the policy is
  unchanged. The valkey-cluster chart exposes it as
  `networkPolicy.metricsFrom`.

### Fixed

- With `spec.networkPolicy.enabled` in the Cluster topology, the generated
  NetworkPolicy now opens the cluster bus port (16379) between the cluster's
  own pods. It only opened the client port, so `CLUSTER MEET` and gossip were
  refused: a new cluster never formed (the bootstrap Job waited forever), and
  turning the policy on for a running cluster cut gossip and failover
  detection between the nodes. The bus port gets its own rule, open to the
  cluster's pods only, not to the `allowFrom` peers. A cluster whose bootstrap
  got stuck needs to be recreated.
- In the Sentinel topology, data pods removed by a scale-down no longer stay
  in every Sentinel as `s_down` replicas (#83). The operator counted only
  entries recorded by IP as stale, and since 0.12.0 the data pods announce
  their DNS name, so a removed pod was never cleaned up and `num-slaves`
  stayed too high. An `s_down` entry under the name of a data pod with an
  ordinal at or above `spec.replicas` now counts as stale, and the operator
  resets the Sentinels one at a time as it does for the other dead entries.

## [0.12.2]

### Changed

- Build: golangci-lint 2.14.0 (was 2.11.4), so `make lint` also builds and
  runs on Go 1.27. Two `ctrl.Result{Requeue: true}`, deprecated in
  controller-runtime, now use `RequeueAfter`.

### Fixed

- With TLS on, the readiness and liveness probes of the data pods and the
  Sentinels no longer make Valkey log `SSL routines::unexpected eof while
  reading` every few seconds (#80). They were TCP checks, which close the
  connection before the TLS handshake. They now run `valkey-cli PING` over TLS
  on the TLS port. The probe skips certificate verification, so an expired
  certificate does not restart every pod at once, and it needs no password.
  The pod template changes, so TLS clusters roll once on upgrade.

## [0.12.1]

### Changed

- Build: Go 1.26 (`go.mod` and the `golang:1.26` builder image), which
  `github.com/prometheus/client_golang` 1.25.0 needs. Dependency bumps:
  `client_golang` to 1.25.0 and `go-redis` to 9.23.0. The code uses the
  Go 1.26 `new(value)` form instead of `ptr.To(value)` where the linter asks
  for it.

### Fixed

- In the Sentinel topology a scale no longer restarts every pod (#77). Since
  0.12.0 the data pods' startup script held `spec.replicas` and
  `spec.sentinel.replicas` as loop bounds, so changing either one changed the
  pod template and the StatefulSet rolled every data pod, the primary included,
  with a failover each time. The Sentinel init script did the same with
  `spec.sentinel.replicas`. The scripts now start from three Sentinels and
  follow the count the Sentinels report (`num-other-sentinels`), and a data pod
  gets the primary's DNS name from the primary itself
  (`CONFIG GET replica-announce-ip`, kept only when it resolves to that IP). The
  upgrade to this release rolls the pods once.
- In the Sentinel topology the operator now cleans up dead Sentinel entries
  (#62). A Sentinel that came back with a new ID (an older operator, or a lost
  volume) left the others counting a dead peer, which raises the majority a
  failover needs, and replica entries recorded by IP before the data pods
  announced their name stayed as `s_down`. When every Sentinel is up, they agree
  on a healthy master and none of them is still finding its peers, the operator
  runs `SENTINEL RESET` on one Sentinel that has such entries, then waits for it
  to find its peers again before the next one. The manual reset from the 0.12.0
  upgrade notes is no longer needed.
- In the Sentinel topology the operator now repairs a data pod that replicates
  from something other than the Sentinels' master, for example a replica
  chained behind another replica. Sentinel never sees such a pod, so it would
  never fail over to it. Once every data pod is ready and the Sentinels agree on
  a master that answers as one, the operator points the stray pod at that
  master and runs `CONFIG REWRITE`, one pod per pass. A healthy Sentinel cluster
  is now rechecked every minute, since this drift raises no watch event.

## [0.12.0]

### Added

- `spec.sentinel.resources` and `spec.metrics.resources` on `ValkeyCluster`
  (v1beta1 and v1alpha1) set the requests and limits of the Sentinel container
  and of the metrics exporter sidecar. `spec.resources` only applies to the
  Valkey container, so these two containers had none, or a namespace
  LimitRange's defaults. Left unset, nothing changes and no pod restarts. The
  `valkey-cluster` chart exposes them as `sentinel.resources` and
  `metrics.resources`.
- `spec.sentinel.downAfterMilliseconds` and `spec.sentinel.failoverTimeout` on
  `ValkeyCluster` (v1beta1 and v1alpha1) to tune Sentinel failure detection and
  failover, which were hard-coded to 5000 and 60000 ms. A change is pushed to
  the running Sentinels with `SENTINEL SET` (only when a value differs), so it
  takes effect without restarting them; the Sentinel ConfigMap carries the same
  values for pods that start later. Left unset, the defaults are unchanged. The
  `valkey-cluster` chart exposes them under `sentinel`.

### Fixed

- In the Sentinel topology a change to the Sentinel config never reached the
  Sentinel pods (#71). The init container copies `sentinel.conf` from the
  ConfigMap only when a pod starts, and the Sentinel pod template carried no
  hash of it. Turning auth off left the running Sentinels with `requirepass`,
  so clients got `NOAUTH` and could not find the primary; a password rotation
  or a TLS change stayed on the old values too. The Sentinel pod template now
  carries a hash of `sentinel.conf`, so such a change rolls the Sentinels one at
  a time. The timings from `spec.sentinel` are left out of the hash, since the
  operator applies them live.
- In the Sentinel topology with persistence off, a primary whose Valkey
  process restarted (OOMKill, failed liveness probe) came back as the primary
  from the `dump.rdb` of an old resync, or empty, and its replicas resynced from
  it (#70). The kubelet restarts the container in place without the init
  container, and Sentinel saw only a `+reboot`, so there was no failover. The
  data container now checks on every start: a pod the Sentinels still report as
  the primary waits without listening until they fail over to a replica that
  holds the data, then starts as its replica. With no failover within 90 s, for
  example with no replica to promote, it starts as the primary with what is on
  disk. A replica that restarts drops its old `dump.rdb`. This changes the data
  pods' command, so they restart once on upgrade, and a primary that restarts
  is now always failed over.
- In the Sentinel topology the data pods ignored the current primary when they
  started (#64): pod-0 always came up as a primary and the others replicated from
  pod-0. After a failover that left a re-created replica chained behind pod-0,
  out of Sentinel's sight, and a re-created pod-0 serving writes as a primary
  from the RDB of its last resync until Sentinel demoted it. The init container
  now asks the Sentinels for the primary (highest config epoch) and replicates
  from it, or starts as the primary when the Sentinels name this pod. An answer
  that is neither this pod nor a reachable primary, such as a primary that is
  restarting, is retried for up to 90 s while the Sentinels fail over, and pod-0
  is the fallback when no Sentinel answers. With persistence off, a pod that
  starts as a replica drops its `dump.rdb`.
- In the Sentinel topology the data pods announced no address, so the primary
  reported its replicas by pod IP and Sentinel tracked them by IP (#63). Every
  re-created pod left a dead entry behind and was not reconfigured under its
  new IP, which could leave a re-created pod-0 as a second primary for good.
  The data pods now announce their DNS name (`replica-announce-ip`), and a
  primary the Sentinels still report by IP is followed by its pod's name.
- Upgrading changes the Sentinel topology's data pods, so they restart once,
  one at a time, with a failover when the primary restarts. Entries that
  Sentinel recorded by IP before the upgrade stay as `s_down` until
  `SENTINEL RESET mymaster` is run on each Sentinel, one at a time, and a
  replica can stay chained behind another one until the next failover or its
  next restart.
- Turning auth off on an existing ValkeyCluster (`spec.auth.enabled` set to
  `false`) now removes the password from the data pods. The init container only
  seeded and re-keyed the operator-managed ACL users (`default`, `replicator`,
  `sentinel-user`) in `users.acl` on the data volume, and left them in place
  once auth was off. The aclfile wins over the now-absent `requirepass`, so the
  pods kept requiring the old password (`NOAUTH`) and the exporter, which no
  longer gets it, could not log in. With auth off the init container now drops
  those users, so `default` is `nopass` again, and keeps the users persisted by
  `ACL SAVE` (ValkeyACL). The change applies on the rolling restart that turning
  auth off already triggers.
- The `valkey-cluster` chart documented `backup.s3.encryption` as
  `"" | AES256 | aws:kms`, but the CRD only accepts `AES256` or `KMS`, so a value
  copied from the chart was rejected at install. It also described
  `backup.s3.kmsKeyId` as required, while it is optional: left empty, uploads
  use the S3 service's default KMS key. The chart values and the `kmsKeyId` field
  description in the CRD now say `KMS`.
- In the Sentinel topology the headless `<name>-sentinel` Service also
  resolved to the data pods, so about half of the connections to
  `<name>-sentinel:26379` were refused (#61). The Sentinel pods now carry a
  `valkey.wellcake.io/plane: sentinel` label, and the operator adds it to the
  Service selector once every Sentinel pod has it, so DNS never goes empty
  during the rollout.
- A Sentinel came back from every restart with a new ID, and the other
  Sentinels kept the old one as a dead peer that still counted toward the
  majority a failover needs (#62). After a few restarts, losing one more
  Sentinel blocked the failover. The init container now carries `sentinel
  myid` and `sentinel current-epoch` over from the previous config on the
  Sentinel's volume, and asks the other Sentinels for the current primary
  (highest config epoch) instead of starting from pod-0 as written in the
  ConfigMap. Dead peers that earlier restarts already left behind stay until
  `SENTINEL RESET mymaster` is run on each Sentinel, one at a time.
- Upgrading changes the Sentinel pod template, so the Sentinel pods restart
  once, one at a time. The data pods do not restart.

## [0.11.0]

### Fixed

- `spec.metrics.serviceMonitor` is now honored for the Cluster and Sentinel
  topologies. Only the Standalone/Replication path created the ServiceMonitor,
  so a Cluster or Sentinel with it set silently got none and its exporter was
  never scraped.
- In the Sentinel topology the data pods and the Sentinel pods carry identical
  labels, so the client Service selected the Sentinel pods too. A connection to
  `<name>:6379` could land on a Sentinel pod and get refused, and the
  ServiceMonitor scraped every Sentinel pod on the exporter port, which showed
  up as one failing target per Sentinel pod. The client, headless and Sentinel
  Services now target named container ports (`valkey`, `metrics`, `sentinel`)
  that only the intended pods declare. Only the Service objects change, so
  upgrading restarts no pods. DNS for the headless names `<name>-headless` and
  `<name>-sentinel` still returns both sets of pods. Sentinel clients should
  list the per-pod names `<name>-sentinel-N.<name>-sentinel:26379` instead.
- The Sentinel topology now works with TLS enabled. With TLS, Sentinel listens
  only on its TLS port 26380 (`port 0` turns the plain port off), but its
  container port, its readiness and liveness probes and the `<name>-sentinel`
  Service still used 26379. The probes never passed, so only
  `<name>-sentinel-0` was ever created, the liveness probe kept restarting it
  and the cluster stayed in `Creating`. All of them now use 26380 when TLS is
  on. A cluster that is already stuck needs one manual step after the upgrade:
  delete the `<name>-sentinel-0` pod. The StatefulSet does not replace a pod
  that never became Ready, so that pod keeps the old probes until you delete it.
- With `spec.networkPolicy.enabled` in the Sentinel topology, the generated
  NetworkPolicy also covered the Sentinel pods, which carry the same labels as
  the data pods, but opened only the data and exporter ports. Clients could not
  reach Sentinel on 26379, and Sentinels could not open new connections to each
  other. A link that dropped, for example after a Sentinel restart, did not come
  back, so a failover could lose its quorum. The policy now also opens the
  Sentinel port (26380 with TLS).
- In the Sentinel topology the `<name>-pdb` PodDisruptionBudget also counted
  the Sentinel pods, so it expected 6 pods for 3 data pods. A `minAvailable` or
  percentage from `spec.podDisruptionBudget` applied to both workloads at once,
  and a drain could not evict a Sentinel pod while a data pod was down.
  `<name>-pdb` now covers only the data pods, and the Sentinel pods get their
  own `<name>-sentinel-pdb` with `maxUnavailable: 1`. Upgrading changes only the
  NetworkPolicy and the budgets, so no pod restarts.
- An explicit `false` or `0` on `spec.auth.enabled`,
  `spec.podDisruptionBudget.enabled`, `spec.autoReshard` and
  `spec.backup.retention` is no longer reset to its CRD default. The operator
  rewrote the whole object when adding its finalizer, and these fields were
  dropped on serialization, so the API server re-applied the default: auth got
  enabled, a PDB got created, automatic resharding got turned on, and backup
  retention went from "keep every snapshot" to 7, deleting older snapshots. The
  fields now keep an explicit value through the Go types (see Changed). An object
  that an older operator already reset keeps the default until you apply the
  intended value again. Check `spec.backup.retention` in particular: with 7
  stored, the backup job keeps deleting older snapshots.

### Changed

- Go API: `AuthSpec.Enabled`, `PDBSpec.Enabled` and `ValkeyClusterSpec.AutoReshard`
  are now `*bool`, and `BackupSpec.Retention` is `*int32` (v1beta1 and
  v1alpha1), so an explicit false/0 is told apart from "unset". Use
  `ValkeyClusterSpec.AuthEnabled()`, `ValkeyClusterSpec.AutoReshardEnabled()`
  and `BackupSpec.RetentionCount()` to read them with their default. The CRD
  schema and YAML manifests are unchanged.

## [0.10.0]

### Added

- `spec.metrics.imagePullPolicy` on `ValkeyCluster` (v1beta1 and v1alpha1) to
  set the pull policy of the metrics exporter sidecar independently of the
  Valkey containers. When unset the exporter carries no pull policy, as before,
  so upgrading the operator does not restart existing clusters. The
  `valkey-cluster` chart exposes it as `metrics.imagePullPolicy`.
- The `valkey-cluster` chart exposes `podSecurityContext` and
  `containerSecurityContext`, which the CRD already supported. They are only
  rendered when set, so existing releases render unchanged.

### Changed

- Dependency bump: gomega to 1.44.0.

## [0.9.0]

### Added

- `spec.imagePullSecrets` on `ValkeyCluster` (v1beta1 and v1alpha1) to pull the
  cluster's images from a private registry. The operator sets it on every pod
  it creates: the Valkey and Sentinel StatefulSets (including per-shard ones),
  the backup CronJob, and the restore and cluster bootstrap/scale/reshard Jobs.
  Leaving it unset changes nothing, so upgrading the operator does not restart
  existing clusters. The `valkey-cluster` chart exposes it as
  `imagePullSecrets`.

### Changed

- Dependency bumps: Kubernetes libraries to 0.35.9, ginkgo to 2.33.0, and
  gomega to 1.43.1.

## [0.8.2]

### Changed

- Dependency bumps: ginkgo to 2.32.2, gomega to 1.43.0, docker/setup-qemu-action
  to 4.4.0, docker/setup-buildx-action to 4.4.1, and docker/build-push-action
  to 7.4.0.
- README links the Helm charts published as OCI artifacts on GHCR.

## [0.8.1]

### Changed

- Dependency bumps: Kubernetes libraries to 0.35.8, ginkgo to 2.32.1, and
  docker/setup-buildx-action to 4.3.0.

## [0.8.0]

### Changed

- Bumped the `github.com/redis/go-redis/v9` client to 9.22.0.

### Fixed

- The e2e suite retries the cert-manager install, so a transient GitHub download
  error (a 503) no longer fails the whole pipeline in `BeforeSuite`.

## [0.7.2]

### Added

- Replication clusters also get a `<cluster>-replicas` Service that load-balances
  across the replica pods only, for spreading reads. It completes the read/write
  split started in 0.7.1: `<cluster>-primary` for writes, `<cluster>-replicas` for
  reads, and the cluster-wide `<cluster>` Service across all pods. It reuses the
  same `valkey.wellcake.io/role` label the operator already maintains, so a pod
  demoted on failover starts serving reads through it automatically.

## [0.7.1]

### Added

- Replication clusters now get a `<cluster>-primary` Service that resolves to the
  current primary only, giving write clients a stable endpoint. The cluster-wide
  client Service (`<cluster>`) load-balances across the primary and its replicas,
  so a client that must write would randomly land on a read-only replica. The
  operator stamps a `valkey.wellcake.io/role` label (`primary`/`replica`) on the
  data pods and moves it on failover, and the primary Service selects
  `role=primary`. Fixes [#30](https://github.com/melancholictheory/wellcake/issues/30).

## [0.7.0]

### Added

- Cluster topology now recovers automatically from the loss of a **majority of
  primaries**. Gossip cannot fix this on its own: voting a replica in needs a
  master quorum that no longer exists, so the cluster would otherwise sit in
  `cluster_state:fail` with unserved slots indefinitely. The
  operator confirms each dead primary is fenced from two independent
  perspectives (the k8s API view of pod/node liveness AND a direct data-path
  check), waits out a debounce so it never races a failover gossip could still
  perform, then issues `CLUSTER FAILOVER TAKEOVER` on the most up-to-date
  surviving replica of each shard. The re-created primaries rejoin as replicas
  via their retained PVCs. Automatic for the Cache profile; opt-in for Durable
  (via `valkey.wellcake.io/quorum-takeover: "true"`, since a forced takeover can
  drop acknowledged writes). Surfaced through `status.quorumDownSince` and the
  `failover_total{reason="cluster-takeover"}` metric. See ADR 0006. Validated
  live on k3d: majority of primaries fenced, cluster recovered to `ok` with 0
  data loss and the fenced primaries rejoining as replicas.

### Changed

- Replicas now authenticate to their primary as a dedicated, least-privilege ACL
  user (`replicator`, granting only `+psync +replconf +ping` and no key access)
  via `masteruser`, instead of the full-access default user, so a leaked
  replication credential can neither read nor write data. It is seeded for every
  replicating topology (all but Standalone). Password rotation re-keys it (and the
  Sentinel user) in place, so an in-place rotation keeps the replica links alive.
  The `replicator` and `sentinel-user` names are reserved and rejected by ValkeyACL.

## [0.6.0]

### Changed

- The operator chart now ships its CRDs as **templates** instead of a top-level
  `crds/` directory, so `helm upgrade` applies schema changes. Helm installs
  `crds/` exactly once and silently ignores it afterwards, which left every
  upgraded install on the schema it was first installed with: fields added since
  (`spec.logging`, `spec.podSecurityContext`, and others) never reached the
  cluster. Two new values control this: `crd.enabled` (skip CRD installation
  when they are managed elsewhere) and `crd.keep` (default `true`, stamping
  `helm.sh/resource-policy: keep` so `helm uninstall` does not delete the CRDs
  and, with them, every ValkeyCluster).

  **Upgrading from chart 0.5.1 or earlier requires a one-time adoption step.**
  The existing CRDs carry no Helm ownership metadata, so the first upgrade fails
  with `invalid ownership metadata`. Relabel them once (nothing is deleted, so
  stored resources are untouched), then upgrade normally:

  ```sh
  for crd in valkeyclusters.cache.wellcake.io valkeyacls.cache.wellcake.io; do
    kubectl label crd "$crd" app.kubernetes.io/managed-by=Helm --overwrite
    kubectl annotate crd "$crd" \
      meta.helm.sh/release-name=<release> \
      meta.helm.sh/release-namespace=<namespace> --overwrite
  done
  ```

## [0.5.1]

### Added

- The published Helm charts are now signed with cosign, keyless, using the
  release workflow's own GitHub OIDC identity, so there is no private key to
  store or rotate. Charts are signed **by digest**, so a signature binds to that
  exact artifact and cannot be voided by moving a tag. Verify one with:

  ```sh
  cosign verify ghcr.io/melancholictheory/charts/valkey-operator:<version> \
    --certificate-identity-regexp '^https://github\.com/melancholictheory/wellcake/\.github/workflows/release\.yml@' \
    --certificate-oidc-issuer https://token.actions.githubusercontent.com
  ```

## [0.5.0]

Data-plane telemetry and resilience work built on Valkey 9.1+. Every directive is
version-gated, so older servers are unaffected.

### Added

- `valkey_operator_tls_cert_expiry_seconds`: seconds until the earliest-expiring
  served certificate across a cluster's pods (Valkey 9.1+). Valkey does not
  refuse to start on an expired certificate, so this is what catches a stalled
  cert-manager renewal that the automatic reload would otherwise hide.
- `valkey_operator_thread_utilization_ratio`: true 0-1 thread utilization from
  the Valkey 9.1+ active-time counters. Under I/O threading, process CPU sits
  near 100% because threads busy-poll, so CPU% misleads rightsizing.
- `valkey_operator_zone_colocated_groups`: replication groups (per shard for
  Cluster) whose pods all landed in one availability zone. The operator's zone
  spread is a soft constraint, so the scheduler can quietly void the HA it
  implies. Works on any Valkey version; requires the chart's ClusterRole variant,
  which now grants read access to nodes.
- `hash-seed` pinned per cluster on Valkey 9.1+, so a primary and its replicas
  return identical SCAN-family results and cursors survive the failovers and pod
  replacements the operator drives.

### Changed

- Durable Cluster primaries on Valkey 9.0+ now also carry the `safe` shutdown
  token, so descheduling that cannot fail over becomes visible instead of
  silently dropping a slot owner. Cache keeps `failover` alone, since `safe`
  would stall a drain on an availability-first profile.

## [0.4.0]

Exploits Valkey 9.1+ features surfaced by a feature-gap review. Every directive
is version-gated, so older servers are unaffected.

### Added

- `spec.logging.format` (`json` | `logfmt` | `legacy`) renders `log-format` for
  structured server logs, gated on Valkey 9.1+ (opt-in; unset keeps the default).
- `cluster-config-save-behavior best-effort` on memory-backed (Cache) Cluster
  pods running Valkey 9.1+, so a failed `nodes.conf` save no longer crashes an
  availability-first pod. Durable/PVC clusters keep the safe `sync` default.

### Changed

- Cluster pods running Valkey 9.0+ now set an explicit
  `terminationGracePeriodSeconds` (30s), giving the graceful SIGTERM manual
  failover a guaranteed time budget instead of relying on the Kubernetes default.

## [0.3.0]

### Added

- The `valkey-cluster` chart can create the release Namespace and label it with
  the Pod Security Standards (`namespace.create`, `namespace.podSecurityStandard`),
  so the restricted-PSA-compatible Valkey pods are actually enforced (S2).

### Changed

- The validating webhook now rejects `profile: Durable` on a `Replication`
  topology at create time. That combination relies on operator-arbitrated
  failover, which has a split-brain window on a network partition (AR1/EC1).
  Acknowledge the risk to proceed by setting the annotation
  `valkey.wellcake.io/accept-replication-durability-risk: "true"`; for durable
  data prefer `Sentinel` or `Cluster`. Existing clusters are unaffected on update.
- The Sentinel ACL user is narrowed from all commands to the minimal Sentinel
  command set (health/role checks, the `__sentinel__:hello` pub/sub, the failover
  transaction, `CONFIG REWRITE`, and `CLIENT`/`SCRIPT KILL`). It still carries no
  key access, the least privilege for the user Sentinel authenticates as (S1).

## [0.2.0]

Hardens auth handling and makes every operator-managed pod compatible with the
restricted Pod Security Standard.

### Added

- Pod- and container-level security contexts via new `spec.podSecurityContext`
  and `spec.containerSecurityContext` fields. When unset, the operator applies
  restricted-PSA-compatible defaults to every pod it creates — the StatefulSets,
  the cluster bootstrap/scale/reshard Jobs, and the backup/restore Jobs — so they
  are admitted in namespaces enforcing the `restricted` policy.
- The operator watches a user-managed `spec.auth.existingSecret` and rolls the
  cluster when it changes, so an external password rotation is picked up.

### Changed

- Auth passwords are escaped when rendered into `valkey.conf`, fixing startup
  failures for passwords containing characters meaningful to the config/ACL
  parser (quotes, spaces, `#`, and similar).
- The default ACL user is seeded by SHA-256 hash and re-seeded when the password
  changes, so a rotated `existingSecret` takes effect without manually wiping
  `users.acl`.

## [0.1.1]

### Added

- Artifact Hub annotations on the operator and cluster Helm charts.

## [0.1.0]

First public release of the operator. Highlights of the initial feature set:

### Added

- `ValkeyCluster` CRD covering four topologies: Standalone, Replication,
  Sentinel, and Cluster.
- `ValkeyACL` CRD for declarative ACL users (applied to all nodes of a shard in
  Cluster mode).
- API versions `v1alpha1` (served) and `v1beta1` (hub/storage) with conversion.
- Dual-track profiles: `Cache` (allkeys-lru, persistence off) and `Durable`
  (noeviction, RDB+AOF).
- Operator-driven failover for Replication (offset-based promotion, split-brain
  protection) and manual failover via the kubectl plugin.
- Proactive zero-downtime rolling restart for Replication / Cluster / Sentinel
  (ADR 0004, opt-in via `valkey.wellcake.io/proactive-rollout`).
- Cluster bootstrap, scale-up/scale-down, and `autoReshard`; Atomic Slot
  Migration on Valkey 9.1+ (ADR 0001).
- Per-shard workload mode (`spec.perShardWorkload`, experimental; ADR 0005) for
  shard-aware anti-affinity and clean shard scale-down.
- S3 backups (CronJob, retention, SSE, per-shard for Cluster) and restore via
  `spec.restoreFrom`.
- Multi-region async replication via `spec.replicateFrom`, including cross-CA
  mTLS through a merged trust bundle (`replicateFrom.caSecret`).
- No-restart secret rotation: in-place password rotation
  (`valkey.wellcake.io/rotate-password`) and TLS cert auto-reload on cert-manager
  renewal.
- TLS via cert-manager Issuer or an existing Secret.
- Prometheus metrics, optional ServiceMonitor and PrometheusRule.
- `kubectl valkey` plugin (status / cli / backup / restart / reshard / failover /
  hibernate / certificate / report).
- Helm charts for the operator and for individual clusters; validating /
  mutating / conversion webhooks (opt-in).
- CEL XValidation for immutable and conditional fields; config-hash-driven
  rolling restarts; version-gated Valkey 9.x resilience directives.

[0.16.1]: https://github.com/melancholictheory/wellcake/releases/tag/v0.16.1
[0.16.0]: https://github.com/melancholictheory/wellcake/releases/tag/v0.16.0
[0.15.0]: https://github.com/melancholictheory/wellcake/releases/tag/v0.15.0
[0.14.3]: https://github.com/melancholictheory/wellcake/releases/tag/v0.14.3
[0.14.2]: https://github.com/melancholictheory/wellcake/releases/tag/v0.14.2
[0.14.1]: https://github.com/melancholictheory/wellcake/releases/tag/v0.14.1
[0.14.0]: https://github.com/melancholictheory/wellcake/releases/tag/v0.14.0
[0.13.1]: https://github.com/melancholictheory/wellcake/releases/tag/v0.13.1
[0.13.0]: https://github.com/melancholictheory/wellcake/releases/tag/v0.13.0
[0.12.3]: https://github.com/melancholictheory/wellcake/releases/tag/v0.12.3
[0.12.2]: https://github.com/melancholictheory/wellcake/releases/tag/v0.12.2
[0.12.1]: https://github.com/melancholictheory/wellcake/releases/tag/v0.12.1
[0.12.0]: https://github.com/melancholictheory/wellcake/releases/tag/v0.12.0
[0.11.0]: https://github.com/melancholictheory/wellcake/releases/tag/v0.11.0
[0.10.0]: https://github.com/melancholictheory/wellcake/releases/tag/v0.10.0
[0.9.0]: https://github.com/melancholictheory/wellcake/releases/tag/v0.9.0
[0.8.2]: https://github.com/melancholictheory/wellcake/releases/tag/v0.8.2
[0.8.1]: https://github.com/melancholictheory/wellcake/releases/tag/v0.8.1
[0.8.0]: https://github.com/melancholictheory/wellcake/releases/tag/v0.8.0
[0.7.2]: https://github.com/melancholictheory/wellcake/releases/tag/v0.7.2
[0.7.1]: https://github.com/melancholictheory/wellcake/releases/tag/v0.7.1
[0.7.0]: https://github.com/melancholictheory/wellcake/releases/tag/v0.7.0
[0.6.0]: https://github.com/melancholictheory/wellcake/releases/tag/v0.6.0
[0.5.1]: https://github.com/melancholictheory/wellcake/releases/tag/v0.5.1
[0.5.0]: https://github.com/melancholictheory/wellcake/releases/tag/v0.5.0
[0.4.0]: https://github.com/melancholictheory/wellcake/releases/tag/v0.4.0
[0.3.0]: https://github.com/melancholictheory/wellcake/releases/tag/v0.3.0
[0.2.0]: https://github.com/melancholictheory/wellcake/releases/tag/v0.2.0
[0.1.1]: https://github.com/melancholictheory/wellcake/releases/tag/v0.1.1
[0.1.0]: https://github.com/melancholictheory/wellcake/releases/tag/v0.1.0
