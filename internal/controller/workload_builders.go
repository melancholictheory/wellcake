/*
Copyright 2026 The Wellcake Authors.
*/

package controller

import (
	"fmt"
	"strconv"

	cachev1beta1 "github.com/melancholictheory/wellcake/api/v1beta1"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
)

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
