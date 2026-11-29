/*
Copyright 2026 The Wellcake Authors.
*/

package controller

import (
	"context"
	"fmt"
	"strings"

	cachev1beta1 "github.com/melancholictheory/wellcake/api/v1beta1"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
)

// renderSentinelConf assembles the sentinel.conf served via ConfigMap. The
// monitored master starts as pod-0; Sentinel will rewrite this file in place
// after a failover, so we mount via a directory copy rather than directly.
func renderSentinelConf(vc *cachev1beta1.ValkeyCluster) string {
	quorum := vc.Spec.Sentinel.Quorum
	if quorum == 0 {
		quorum = vc.Spec.Sentinel.Replicas/2 + 1
	}
	primary := fmt.Sprintf("%s-0.%s.%s.svc.cluster.local", statefulSetName(vc), headlessServiceName(vc), vc.Namespace)
	port := valkeyClientPort(vc)

	conf := fmt.Sprintf(`port %d
dir %s
sentinel monitor %s %s %d %d
sentinel down-after-milliseconds %s %d
sentinel failover-timeout %s %d
sentinel parallel-syncs %s 1
sentinel resolve-hostnames yes
sentinel announce-hostnames yes
`, sentinelPort, dataMountPath, sentinelMasterName, primary, port, quorum,
		sentinelMasterName, sentinelDownAfterMs(vc), sentinelMasterName, sentinelFailoverTimeout(vc), sentinelMasterName)

	if vc.Spec.AuthEnabled() {
		conf += fmt.Sprintf("sentinel auth-user %s %s\n", sentinelMasterName, sentinelACLUser)
	}
	if tlsEnabled(vc) {
		conf += fmt.Sprintf(`tls-port %d
port 0
tls-cert-file %s/tls.crt
tls-key-file %s/tls.key
tls-ca-cert-file %s/ca.crt
tls-replication yes
tls-auth-clients optional
`, sentinelTLSPort, tlsMountPath, tlsMountPath, tlsMountPath)
	}
	return conf
}

// sentinelListenPort is the port Sentinel actually serves on. With TLS,
// renderSentinelConf moves it to tls-port and sets `port 0`, so the container
// port, the probes, the Service and the operator's own dial must all follow it.
func sentinelListenPort(vc *cachev1beta1.ValkeyCluster) int32 {
	if tlsEnabled(vc) {
		return sentinelTLSPort
	}
	return sentinelPort
}

func (r *ValkeyClusterReconciler) ensureSentinelConfigMap(ctx context.Context, vc *cachev1beta1.ValkeyCluster, password string) (string, error) {
	cm := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:      vc.Name + "-sentinel-config-v2",
			Namespace: vc.Namespace,
			Labels:    sentinelLabels(vc),
		},
		Data: map[string]string{sentinelConfigName: renderSentinelConf(vc)},
	}
	hash := sentinelConfigHash(cm.Data[sentinelConfigName])
	hash, err := r.authConfigHash(ctx, vc, hash, password, sentinelMetricsEnabled(vc))
	if err != nil {
		return "", err
	}
	if err := controllerutil.SetControllerReference(vc, cm, r.Scheme); err != nil {
		return "", err
	}
	var existing corev1.ConfigMap
	err = r.Get(ctx, client.ObjectKeyFromObject(cm), &existing)
	if apierrors.IsNotFound(err) {
		return hash, r.Create(ctx, cm)
	}
	if err != nil {
		return "", err
	}
	if existing.Data[sentinelConfigName] == cm.Data[sentinelConfigName] &&
		len(existing.Data) == len(cm.Data) && labelsContained(cm.Labels, existing.Labels) {
		return hash, nil
	}
	existing.Data = cm.Data
	existing.Labels = cm.Labels
	return hash, r.Update(ctx, &existing)
}

// sentinelConfigHash hashes sentinel.conf for the Sentinel pod template, so a
// change that only takes effect on restart (auth, TLS, port) rolls the Sentinel
// pods. The ConfigMap only seeds runtime-sentinel.conf when a pod starts. The
// timings are left out: applySentinelTimings sets them live with SENTINEL SET.
func sentinelConfigHash(conf string) string {
	var kept []string
	for line := range strings.SplitSeq(conf, "\n") {
		if strings.HasPrefix(line, "sentinel down-after-milliseconds ") || strings.HasPrefix(line, "sentinel failover-timeout ") {
			continue
		}
		kept = append(kept, line)
	}
	return configHashFromData(map[string]string{sentinelConfigName: strings.Join(kept, "\n")})
}

func (r *ValkeyClusterReconciler) ensureSentinelService(ctx context.Context, vc *cachev1beta1.ValkeyCluster) error {
	port := sentinelListenPort(vc)
	// Select on sentinelPlaneLabel only once every Sentinel pod carries it.
	// Switching earlier would drop the unlabeled pods from the headless Service
	// mid-rollout, and with them the DNS names the Sentinels use to reach each
	// other.
	selector := sentinelLabels(vc)
	labeled, err := r.sentinelPodsLabeled(ctx, vc)
	if err != nil {
		return err
	}
	if labeled {
		selector = sentinelPodLabels(vc)
	}
	svc := &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{
			Name:      sentinelStatefulSetName(vc),
			Namespace: vc.Namespace,
			Labels:    sentinelLabels(vc),
		},
		Spec: corev1.ServiceSpec{
			Type:                     corev1.ServiceTypeClusterIP,
			ClusterIP:                corev1.ClusterIPNone,
			PublishNotReadyAddresses: true,
			Selector:                 selector,
			Ports: []corev1.ServicePort{{
				Name:       componentSentinel,
				Port:       port,
				TargetPort: intstr.FromString(componentSentinel),
				Protocol:   corev1.ProtocolTCP,
			}},
		},
	}
	if sentinelMetricsEnabled(vc) {
		svc.Spec.Ports = append(svc.Spec.Ports, corev1.ServicePort{
			Name:       sentinelMetricsPortName,
			Port:       exporterPort,
			TargetPort: intstr.FromString(sentinelExporterPortName),
			Protocol:   corev1.ProtocolTCP,
		})
	}
	if err := controllerutil.SetControllerReference(vc, svc, r.Scheme); err != nil {
		return err
	}
	return r.applyService(ctx, svc)
}

// sentinelPodsLabeled reports whether every existing Sentinel pod carries
// sentinelPlaneLabel (true when there are none yet).
func (r *ValkeyClusterReconciler) sentinelPodsLabeled(ctx context.Context, vc *cachev1beta1.ValkeyCluster) (bool, error) {
	var list corev1.PodList
	if err := r.List(ctx, &list, client.InNamespace(vc.Namespace), client.MatchingLabels(sentinelLabels(vc))); err != nil {
		return false, err
	}
	sts := sentinelStatefulSetName(vc)
	for i := range list.Items {
		p := &list.Items[i]
		if _, ok := ordinalFromPodName(p.Name, sts); !ok {
			continue // a data pod: same labels, different StatefulSet
		}
		if p.Labels[sentinelPlaneLabel] != componentSentinel {
			return false, nil
		}
	}
	return true, nil
}

func (r *ValkeyClusterReconciler) ensureSentinelStatefulSet(ctx context.Context, vc *cachev1beta1.ValkeyCluster, configHash string, holdTemplate bool) (*appsv1.StatefulSet, error) {
	sts := buildSentinelStatefulSet(vc, proactiveRolloutEnabled(vc))
	if configHash != "" {
		sts.Spec.Template.Annotations = map[string]string{configHashAnnotation: configHash}
	}
	if err := controllerutil.SetControllerReference(vc, sts, r.Scheme); err != nil {
		return nil, err
	}
	var existing appsv1.StatefulSet
	err := r.Get(ctx, client.ObjectKeyFromObject(sts), &existing)
	if apierrors.IsNotFound(err) {
		if err := r.Create(ctx, sts); err != nil {
			return nil, err
		}
		return sts, nil
	}
	if err != nil {
		return nil, err
	}
	existing.Spec.Replicas = sts.Spec.Replicas
	if !holdTemplate {
		existing.Spec.Template = sts.Spec.Template
	}
	// OnDelete or RollingUpdate follows the proactive-rollout annotation, which
	// can be set or removed on an existing cluster.
	existing.Spec.UpdateStrategy = sts.Spec.UpdateStrategy
	existing.Labels = sts.Labels
	if err := r.Update(ctx, &existing); err != nil {
		return nil, err
	}
	return &existing, nil
}

func buildSentinelStatefulSet(vc *cachev1beta1.ValkeyCluster, proactive bool) *appsv1.StatefulSet {
	labels := sentinelLabels(vc)
	replicas := vc.Spec.Sentinel.Replicas
	image := vc.Spec.Sentinel.Image
	if image == "" {
		image = vc.Spec.Image
	}
	port := sentinelListenPort(vc)

	volumeMounts := []corev1.VolumeMount{
		{Name: configVolumeName, MountPath: "/etc/sentinel", ReadOnly: true},
		{Name: dataVolumeName, MountPath: dataMountPath},
	}
	if tlsEnabled(vc) {
		volumeMounts = append(volumeMounts, corev1.VolumeMount{Name: tlsVolumeName, MountPath: tlsMountPath, ReadOnly: true})
	}

	volumes := []corev1.Volume{
		{
			Name: "config",
			VolumeSource: corev1.VolumeSource{
				ConfigMap: &corev1.ConfigMapVolumeSource{
					LocalObjectReference: corev1.LocalObjectReference{Name: vc.Name + "-sentinel-config-v2"},
				},
			},
		},
	}
	if tlsEnabled(vc) {
		volumes = append(volumes, corev1.Volume{
			Name:         tlsVolumeName,
			VolumeSource: corev1.VolumeSource{Secret: &corev1.SecretVolumeSource{SecretName: tlsSecretName(vc)}},
		})
	}

	pvc := corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Name: dataVolumeName, Labels: labels},
		Spec: corev1.PersistentVolumeClaimSpec{
			AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
			Resources: corev1.VolumeResourceRequirements{
				Requests: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("1Gi")},
			},
		},
	}
	if vc.Spec.Storage != nil && vc.Spec.Storage.StorageClassName != nil {
		pvc.Spec.StorageClassName = vc.Spec.Storage.StorageClassName
	}

	sts := &appsv1.StatefulSet{
		ObjectMeta: metav1.ObjectMeta{
			Name:      sentinelStatefulSetName(vc),
			Namespace: vc.Namespace,
			Labels:    labels,
		},
		Spec: appsv1.StatefulSetSpec{
			Replicas: &replicas,
			// OnDelete when opted into the proactive rollout (ADR 0004): the
			// operator drives the Sentinel pods one at a time itself; otherwise the
			// StatefulSet controller's RollingUpdate handles them.
			UpdateStrategy: updateStrategyFor(proactive),
			ServiceName:    sentinelStatefulSetName(vc),
			Selector:       &metav1.LabelSelector{MatchLabels: labels},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: podLabelsFor(vc, sentinelPodLabels(vc))},
				Spec: corev1.PodSpec{
					InitContainers: []corev1.Container{{
						Name:            "sentinel-init",
						Image:           image,
						ImagePullPolicy: vc.Spec.ImagePullPolicy,
						Command:         []string{shellCmd, "-c", renderSentinelInitScript(vc)},
						Env:             sentinelInitEnv(vc),
						VolumeMounts:    volumeMounts,
						SecurityContext: containerSecurityContext(vc),
					}},
					Containers: []corev1.Container{{
						Name:            componentSentinel,
						Image:           image,
						ImagePullPolicy: vc.Spec.ImagePullPolicy,
						Command:         []string{"valkey-server"},
						Args:            []string{dataMountPath + "/runtime-sentinel.conf", "--sentinel"},
						Ports: []corev1.ContainerPort{{
							Name:          componentSentinel,
							ContainerPort: port,
							Protocol:      corev1.ProtocolTCP,
						}},
						Resources:       vc.Spec.Sentinel.Resources,
						VolumeMounts:    volumeMounts,
						ReadinessProbe:  valkeyProbe(vc, port, 5, 5),
						LivenessProbe:   valkeyProbe(vc, port, 15, 20),
						SecurityContext: containerSecurityContext(vc),
					}},
					Volumes:                   volumes,
					ImagePullSecrets:          vc.Spec.ImagePullSecrets,
					SecurityContext:           podSecurityContext(vc),
					NodeSelector:              vc.Spec.NodeSelector,
					Tolerations:               vc.Spec.Tolerations,
					Affinity:                  sentinelAffinity(vc),
					TopologySpreadConstraints: defaultTopologySpread(vc),
				},
			},
			VolumeClaimTemplates: []corev1.PersistentVolumeClaim{pvc},
		},
	}
	if vc.Spec.AuthEnabled() {
		sentinel := &sts.Spec.Template.Spec.Containers[0]
		sentinel.Command = []string{shellCmd, "-c", refreshRuntimeAuth(true) + "exec valkey-server " + dataMountPath + "/runtime-sentinel.conf --sentinel"}
		sentinel.Args = nil
		sentinel.Env = sentinelInitEnv(vc)
		if sentinelMetricsEnabled(vc) {
			sentinel.Env = append(sentinel.Env, internalAuthPasswordEnv(vc))
		}
	}
	if sentinelMetricsEnabled(vc) {
		sts.Spec.Template.Spec.Containers = append(sts.Spec.Template.Spec.Containers, buildSentinelExporter(vc))
	}
	return sts
}

// sentinelAffinity is the default pod anti-affinity plus the node affinity of
// spec.affinity, so the Sentinels can be pinned to the same nodes as the data
// pods. The pod (anti-)affinity terms of spec.affinity are not reused: their
// label selectors are written for the data pods, and applied to the Sentinels
// too they can leave them unschedulable (a required anti-affinity on the
// instance label would need a node per data pod and per Sentinel).
func sentinelAffinity(vc *cachev1beta1.ValkeyCluster) *corev1.Affinity {
	a := defaultAntiAffinity(vc)
	if vc.Spec.Affinity != nil {
		a.NodeAffinity = vc.Spec.Affinity.NodeAffinity.DeepCopy()
	}
	return a
}

func sentinelLabels(vc *cachev1beta1.ValkeyCluster) map[string]string {
	l := labelsFor(vc)
	l[componentLabel] = componentSentinel
	return l
}

// sentinelPodLabels are the Sentinel pod template labels: sentinelLabels plus
// sentinelPlaneLabel. The data pods carry the same sentinelLabels, and the
// StatefulSet selectors (immutable) cannot change, so only this extra label
// tells the two workloads apart for the headless Sentinel Service.
func sentinelPodLabels(vc *cachev1beta1.ValkeyCluster) map[string]string {
	l := sentinelLabels(vc)
	l[sentinelPlaneLabel] = componentSentinel
	return l
}

// sentinelInitEnv gives the init container the password it needs to ask the
// other Sentinels for the current primary.
func sentinelInitEnv(vc *cachev1beta1.ValkeyCluster) []corev1.EnvVar {
	if !vc.Spec.AuthEnabled() {
		return nil
	}
	return []corev1.EnvVar{{Name: envValkeyPassword, ValueFrom: secretRef(authSecretName(vc), secretKeyPassword)}}
}

// renderSentinelInitScript builds runtime-sentinel.conf from the ConfigMap on
// every start, so auth, TLS and timing changes always apply. Two things carry
// over instead:
//   - the Sentinel's identity (myid, current-epoch) from the previous
//     runtime-sentinel.conf on the PVC. A new ID on every restart leaves the old
//     one with the other Sentinels as a dead peer, which counts against the
//     majority a failover needs.
//   - the monitored primary, taken from the other Sentinels (the answer with the
//     highest config-epoch). The ConfigMap only knows pod-0, so without this a
//     re-created Sentinel reports pod-0 as the primary until hello messages
//     correct it. With no answer (first bootstrap) the ConfigMap value stands.
func renderSentinelInitScript(vc *cachev1beta1.ValkeyCluster) string {
	auth := ""
	if vc.Spec.AuthEnabled() {
		auth = noAuthWarningArgs
	}
	tlsArgs := ""
	if tlsEnabled(vc) {
		tlsArgs = fmt.Sprintf(" --tls --cacert %[1]s/%[2]s --cert %[1]s/%[3]s --key %[1]s/%[4]s",
			tlsMountPath, secretKeyTLSCACert, secretKeyTLSCert, secretKeyTLSKey)
	}
	return fmt.Sprintf(`set -eu
umask 077
RT=%[1]s/runtime-sentinel.conf
NEW="$RT.new"
cp /etc/sentinel/%[2]s "$NEW"
if [ -f "$RT" ]; then
  awk '$1 == "sentinel" && ($2 == "myid" || $2 == "current-epoch")' "$RT" >> "$NEW"
fi
STS=%[3]s
ME="${HOSTNAME##*-}"
BEST_EPOCH=-1
BEST_HOST=""
BEST_PORT=""
# The Sentinel count is not rendered here, so a Sentinel scale does not roll the
# Sentinels: start at the CRD minimum and raise it to what the others report.
i=0
n=3
while [ "$i" -lt "$n" ]; do
  if [ "$i" != "$ME" ]; then
    OUT=$(timeout 3 valkey-cli -h "$STS-$i.$STS" -p %[4]d%[5]s%[6]s SENTINEL MASTER %[7]s 2>/dev/null || true)
    set -- $(printf '%%s
' "$OUT" | awk 'NR %% 2 == 1 { k = $0 } NR %% 2 == 0 { v[k] = $0 } END { if (v["ip"] != "" && v["config-epoch"] ~ /^[0-9]+$/ && v["num-other-sentinels"] ~ /^[0-9]+$/) print v["ip"], v["port"], v["config-epoch"], v["num-other-sentinels"] }')
    if [ "$#" -eq 4 ]; then
      if [ "$(($4 + 1))" -gt "$n" ]; then
        n=$(($4 + 1))
      fi
      if [ "$3" -gt "$BEST_EPOCH" ]; then
        BEST_HOST=$1
        BEST_PORT=$2
        BEST_EPOCH=$3
      fi
    fi
  fi
  i=$((i + 1))
done
if [ -n "$BEST_HOST" ]; then
  echo "monitoring $BEST_HOST:$BEST_PORT (config-epoch $BEST_EPOCH) as reported by the other Sentinels"
  awk -v h="$BEST_HOST" -v p="$BEST_PORT" '$1 == "sentinel" && $2 == "monitor" && $3 == "%[7]s" { $4 = h; $5 = p } { print }' "$NEW" > "$NEW.m"
  mv "$NEW.m" "$NEW"
  echo "sentinel config-epoch %[7]s $BEST_EPOCH" >> "$NEW"
fi
%[8]sif [ -n "${VALKEY_PASSWORD:-}" ]; then
  PASSWORD_ARG=$(printf '%%s' "$VALKEY_PASSWORD" | valkey_config_arg)
  printf 'sentinel auth-pass %[7]s %%s\nrequirepass %%s\n' "$PASSWORD_ARG" "$PASSWORD_ARG" >> "$NEW"
fi
mv "$NEW" "$RT"
`, dataMountPath, sentinelConfigName, sentinelStatefulSetName(vc),
		sentinelListenPort(vc), tlsArgs, auth, sentinelMasterName, shellConfigArg)
}

// sentinelPodNames lists the Sentinel StatefulSet's pod names. Selectors use
// them because the Sentinel pods carry the same labels as the data pods.
func sentinelPodNames(vc *cachev1beta1.ValkeyCluster) []string {
	if vc.Spec.Sentinel == nil {
		return nil
	}
	names := make([]string, 0, vc.Spec.Sentinel.Replicas)
	for i := int32(0); i < vc.Spec.Sentinel.Replicas; i++ {
		names = append(names, fmt.Sprintf("%s-%d", sentinelStatefulSetName(vc), i))
	}
	return names
}

// buildSentinelPDB keeps a drain from evicting more than one Sentinel at a time,
// so the quorum survives. It is separate from the data budget, which excludes
// the Sentinel pods, and does not take spec.podDisruptionBudget values: those
// are sized for the data pods.
func buildSentinelPDB(vc *cachev1beta1.ValkeyCluster) *policyv1.PodDisruptionBudget {
	maxU := intstr.FromInt32(1)
	return &policyv1.PodDisruptionBudget{
		ObjectMeta: metav1.ObjectMeta{
			Name:      sentinelStatefulSetName(vc) + "-pdb",
			Namespace: vc.Namespace,
			Labels:    sentinelLabels(vc),
		},
		Spec: policyv1.PodDisruptionBudgetSpec{
			Selector: &metav1.LabelSelector{
				MatchLabels: sentinelLabels(vc),
				MatchExpressions: []metav1.LabelSelectorRequirement{{
					Key: appsv1.StatefulSetPodNameLabel, Operator: metav1.LabelSelectorOpIn, Values: sentinelPodNames(vc),
				}},
			},
			MaxUnavailable: &maxU,
		},
	}
}
