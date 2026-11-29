/*
Copyright 2026 The Wellcake Authors.
*/

package controller

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"time"

	cachev1beta1 "github.com/melancholictheory/wellcake/api/v1beta1"
	"github.com/melancholictheory/wellcake/internal/valkey"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
)

const (
	sentinelPort    int32 = 26379
	sentinelTLSPort int32 = 26380
	// sentinelPlaneLabel marks the Sentinel pods (value "sentinel"); see sentinelPodLabels.
	sentinelPlaneLabel = cachev1beta1.LabelPlane
	sentinelMasterName = "mymaster"
	sentinelConfigName = "sentinel.conf"
	// Port of the Sentinel exporter sidecar (spec.metrics.sentinel): the
	// container port name (15 characters max) and the Sentinel Service port
	// the ServiceMonitor scrapes.
	sentinelExporterPortName = "exporter"
	sentinelMetricsPortName  = "sentinel-metrics"
	// sentinelACLUser is the dedicated ACL user (seeded on the data nodes by
	// renderInitScript) that Sentinel authenticates as when reaching the
	// monitored master — least data exposure vs the default user.
	sentinelACLUser = "sentinel-user"
	// sentinelACLCommands is the minimal command set this user needs to monitor
	// and fail over the data nodes — the canonical Redis/Valkey Sentinel ACL
	// recommendation: health/role checks (ping/info/role), the
	// __sentinel__:hello pub/sub (subscribe/publish, paired with the &* channel
	// glob), the failover transaction (multi/exec + slaveof a.k.a. REPLICAOF),
	// config|rewrite to persist the new topology, and client|kill / script|kill
	// to interrupt clients and a running script mid-failover. No key glob — the
	// user can never read or write your data.
	sentinelACLCommands = "+multi +slaveof +ping +exec +subscribe " +
		"+config|rewrite +role +publish +info +client|setname +client|kill +script|kill"
	// replicationACLUser is the dedicated ACL user a REPLICA authenticates as when
	// it connects to its primary (masteruser/masterauth), instead of the
	// full-access default user. If the replication credential ever leaks it can do
	// nothing but replicate: no key access, no arbitrary commands.
	replicationACLUser = "replicator"
	// replicationACLCommands is the minimal set a replica needs on its primary:
	// PSYNC to start/continue the replication stream, REPLCONF for the handshake
	// and ACKs, and PING for keepalive. The stream itself is not ACL-checked per
	// key, so no key glob is granted.
	replicationACLCommands = "+psync +replconf +ping"

	// Sentinel timings applied when spec.sentinel leaves them at zero.
	defaultSentinelDownAfterMs     int32 = 5000
	defaultSentinelFailoverTimeout int32 = 60000
)

// sentinelDownAfterMs returns the configured down-after-milliseconds, or the default.
func sentinelDownAfterMs(vc *cachev1beta1.ValkeyCluster) int32 {
	if v := vc.Spec.Sentinel.DownAfterMilliseconds; v > 0 {
		return v
	}
	return defaultSentinelDownAfterMs
}

// sentinelFailoverTimeout returns the configured failover-timeout, or the default.
func sentinelFailoverTimeout(vc *cachev1beta1.ValkeyCluster) int32 {
	if v := vc.Spec.Sentinel.FailoverTimeout; v > 0 {
		return v
	}
	return defaultSentinelFailoverTimeout
}

// reconcileSentinel brings up Replication primitives plus a separate
// StatefulSet of Sentinel pods that monitor the primary and elect a new one
// on its failure. Once Sentinel is up the operator's own failover loop is
// disabled — Sentinel quorum is authoritative.
func (r *ValkeyClusterReconciler) reconcileSentinel(ctx context.Context, vc *cachev1beta1.ValkeyCluster) (ctrl.Result, error) {
	if vc.Spec.Sentinel == nil || vc.Spec.Sentinel.Replicas < 3 {
		return ctrl.Result{}, r.setPhase(ctx, vc,
			"InvalidSpec", "sentinel.replicas must be >= 3 (recommended odd for quorum)")
	}

	password, err := r.ensurePasswordSecret(ctx, vc)
	if err != nil {
		return ctrl.Result{}, fmt.Errorf("password secret: %w", err)
	}
	dialer := r.newClusterDialer(ctx, vc, password)
	r.collectValkeyTelemetry(ctx, vc, dialer)
	if err := r.ensureHeadlessService(ctx, vc); err != nil {
		return ctrl.Result{}, fmt.Errorf("headless service: %w", err)
	}
	if err := r.ensureClientService(ctx, vc); err != nil {
		return ctrl.Result{}, fmt.Errorf("client service: %w", err)
	}
	configHash, err := r.ensureConfigMap(ctx, vc, password)
	if err != nil {
		return ctrl.Result{}, fmt.Errorf("configmap: %w", err)
	}
	sts, err := r.ensureStatefulSet(ctx, vc, configHash)
	if err != nil {
		return ctrl.Result{}, fmt.Errorf("statefulset: %w", err)
	}
	// Data budget first: it stops counting the Sentinel pods before their own
	// budget starts, so no pod is ever covered by both (eviction rejects that).
	if err := r.ensurePDB(ctx, vc); err != nil {
		return ctrl.Result{}, fmt.Errorf("pdb: %w", err)
	}
	if err := r.applyPDB(ctx, vc, buildSentinelPDB(vc)); err != nil {
		return ctrl.Result{}, fmt.Errorf("sentinel pdb: %w", err)
	}
	if err := r.ensureNetworkPolicy(ctx, vc); err != nil {
		return ctrl.Result{}, fmt.Errorf("networkpolicy: %w", err)
	}
	if err := r.ensureMetricsServiceMonitor(ctx, vc); err != nil {
		logf.FromContext(ctx).Error(err, "metrics ServiceMonitor")
	}

	// Sentinel-specific objects.
	sentinelHash, err := r.ensureSentinelConfigMap(ctx, vc, password)
	if err != nil {
		return ctrl.Result{}, fmt.Errorf("sentinel configmap: %w", err)
	}
	if err := r.ensureSentinelService(ctx, vc); err != nil {
		return ctrl.Result{}, fmt.Errorf("sentinel service: %w", err)
	}
	// With RollingUpdate, both StatefulSets would roll at once when both
	// templates change (an operator upgrade): a primary restarting while the
	// Sentinels restart leaves no Sentinel to fail over, and they may not even
	// find each other again (#97). Hold the Sentinels' new template until the
	// data plane has rolled. The proactive rollout already orders the planes.
	holdSentinels := !proactiveRolloutEnabled(vc) && statefulSetRolling(sts)
	sentinelSTS, err := r.ensureSentinelStatefulSet(ctx, vc, sentinelHash, holdSentinels)
	if err != nil {
		return ctrl.Result{}, fmt.Errorf("sentinel statefulset: %w", err)
	}
	// Sentinel topology has no periodic requeue, so retry until every Sentinel
	// runs the configured timings.
	sentinelPending := r.applySentinelTimings(ctx, vc, dialer) || holdSentinels
	// Drop dead Sentinel peers and replica entries, one Sentinel at a time.
	views := r.collectSentinelViews(ctx, vc, dialer)
	if r.resetStaleSentinels(ctx, vc, dialer, views) {
		sentinelPending = true
	}
	// Put back a data pod that replicates from the wrong pod, one per reconcile.
	if r.repairSentinelDataPods(ctx, vc, dialer, views) {
		sentinelPending = true
	}

	if err := r.ensureBackupCronJob(ctx, vc); err != nil {
		return ctrl.Result{}, fmt.Errorf("backup cronjob: %w", err)
	}

	// Proactive rolling restart (ADR 0004), Sentinel topology: when opted in and a
	// rollout is pending (some data or Sentinel pod is on a stale STS revision),
	// the operator owns the rollout under OnDelete — roll data replicas, hand the
	// master over via SENTINEL FAILOVER, then roll the Sentinel pods. While in
	// flight we report Updating and requeue quickly to drive the next step; with
	// nothing pending this is a no-op and the normal readiness status applies.
	if proactiveRolloutEnabled(vc) && sts.Status.ReadyReplicas > 0 {
		inProgress, rerr := r.driveSentinelRollout(ctx, vc, dialer)
		if rerr != nil {
			return ctrl.Result{}, rerr
		}
		if inProgress {
			if err := r.updateSentinelStatus(ctx, vc, sts, sentinelSTS,
				cachev1beta1.PhaseUpdating, "proactive rolling restart in progress"); err != nil {
				return ctrl.Result{}, err
			}
			return ctrl.Result{RequeueAfter: 5 * time.Second}, nil
		}
	}

	// Status: ReadyReplicas counts only Valkey data pods. Sentinel readiness
	// is reflected in the phase/message and Available+Ready conditions.
	phase := cachev1beta1.PhaseCreating
	if sts.Status.ReadyReplicas == *sts.Spec.Replicas && sentinelSTS.Status.ReadyReplicas == *sentinelSTS.Spec.Replicas {
		phase = cachev1beta1.PhaseReady
	}
	// Sentinel drift (dead entries, a replica chained out of view) raises no
	// watch event, so a healthy cluster is still rechecked every minute.
	res := ctrl.Result{RequeueAfter: time.Minute}
	if sentinelPending {
		res.RequeueAfter = 30 * time.Second
	}
	return res, r.updateSentinelStatus(ctx, vc, sts, sentinelSTS, phase, "")
}

// sentinelTimings returns the SENTINEL SET options the operator keeps in sync on
// running Sentinels, in a stable order.
func sentinelTimings(vc *cachev1beta1.ValkeyCluster) [][2]string {
	return [][2]string{
		{"down-after-milliseconds", strconv.Itoa(int(sentinelDownAfterMs(vc)))},
		{"failover-timeout", strconv.Itoa(int(sentinelFailoverTimeout(vc)))},
	}
}

// applySentinelTimings pushes the configured timings to every Ready Sentinel.
// The ConfigMap only seeds a Sentinel when its pod starts, so without this a
// change would wait for the next restart. A Sentinel that is not Ready yet
// reads the timings from the ConfigMap when it starts, and the StatefulSet
// status change when it turns Ready triggers another reconcile, so it is
// skipped. It returns true when a Ready Sentinel could not be checked, so the
// caller requeues until every Ready Sentinel is in sync.
func (r *ValkeyClusterReconciler) applySentinelTimings(ctx context.Context, vc *cachev1beta1.ValkeyCluster, dialer *clusterDialer) bool {
	log := logf.FromContext(ctx)
	pods, err := r.listSentinelRolloutPods(ctx, vc)
	if err != nil {
		log.Error(err, "Could not list Sentinel pods")
		return true
	}
	want := sentinelTimings(vc)
	pending := false
	for _, p := range pods {
		if !p.ready {
			continue
		}
		host := sentinelPodFQDN(vc, p.ordinal)
		c := dialer.dialSentinel(ctx, host)
		if c == nil {
			pending = true
			continue
		}
		changed, err := syncSentinelTimings(ctx, c, want)
		c.Close()
		if err != nil {
			log.Error(err, "Could not apply Sentinel timings", "pod", host)
			pending = true
			continue
		}
		if changed {
			log.Info("Applied Sentinel timings", "pod", host,
				"downAfterMilliseconds", sentinelDownAfterMs(vc), "failoverTimeout", sentinelFailoverTimeout(vc))
		}
	}
	return pending
}

// syncSentinelTimings reads the monitored master's settings from one Sentinel and
// issues a single SENTINEL SET for the values that differ — only when needed,
// since every SENTINEL SET makes the Sentinel rewrite its config file. It reports
// whether anything was written.
func syncSentinelTimings(ctx context.Context, c *valkey.Client, want [][2]string) (bool, error) {
	cur, err := c.SentinelMaster(ctx, sentinelMasterName)
	if err != nil {
		return false, err
	}
	var set []string
	for _, kv := range want {
		if cur[kv[0]] != kv[1] {
			set = append(set, kv[0], kv[1])
		}
	}
	if len(set) == 0 {
		return false, nil
	}
	return true, c.SentinelSet(ctx, sentinelMasterName, set...)
}

// pickSentinelToReset decides which Sentinel, if any, gets SENTINEL RESET. A
// Sentinel that came back with a new ID (an older operator, or a lost volume)
// leaves the others counting a dead peer, which raises the majority a failover
// needs; replica entries recorded by IP before the data pods announced their
// name stay as dead entries. RESET drops both and the Sentinel rediscovers the
// live ones within seconds. It is only safe one Sentinel at a time, with every
// Sentinel up and agreeing on a healthy master, and only after the last reset
// one has found its peers again. It returns -1 when nothing is to be done.
func pickSentinelToReset(views []valkey.SentinelView, replicas int32) int32 {
	if len(views) == 0 || int32(len(views)) != replicas {
		return -1
	}
	for _, v := range views {
		if v.Master != views[0].Master || v.Flags != roleMaster || v.OtherSentinels < int(replicas)-1 {
			return -1
		}
	}
	for _, v := range views {
		if v.OtherSentinels > int(replicas)-1 || v.StaleReplicas > 0 {
			return v.Ordinal
		}
	}
	return -1
}

// resetStaleSentinels collects every Ready Sentinel's view and runs SENTINEL
// RESET on the one pickSentinelToReset names. It returns true while some
// Sentinel still has dead entries, so the caller requeues and the next
// Sentinel is handled once this one has found its peers again.
func (r *ValkeyClusterReconciler) resetStaleSentinels(ctx context.Context, vc *cachev1beta1.ValkeyCluster, dialer *clusterDialer, views []valkey.SentinelView) bool {
	log := logf.FromContext(ctx)
	dirty := false
	for _, v := range views {
		if v.OtherSentinels > int(vc.Spec.Sentinel.Replicas)-1 || v.StaleReplicas > 0 {
			dirty = true
		}
	}
	ord := pickSentinelToReset(views, vc.Spec.Sentinel.Replicas)
	if ord < 0 {
		return dirty
	}
	host := sentinelPodFQDN(vc, ord)
	c := dialer.dialSentinel(ctx, host)
	if c == nil {
		return true
	}
	defer c.Close()
	if err := c.SentinelReset(ctx, sentinelMasterName); err != nil {
		log.Error(err, "Could not reset Sentinel", "pod", host)
		return true
	}
	log.Info("Reset Sentinel with dead entries", "pod", host)
	return true
}

// scaledDownDataPod reports whether a host the Sentinels list is one of this
// cluster's data pods removed by a scale-down: its DNS name, with an ordinal at
// or above spec.replicas. Such a pod is not coming back, unlike a pod that is
// restarting.
func scaledDownDataPod(vc *cachev1beta1.ValkeyCluster) func(host string) bool {
	sts := statefulSetName(vc)
	suffix := "." + headlessServiceName(vc) + "." + vc.Namespace + ".svc.cluster.local"
	return func(host string) bool {
		if !strings.HasSuffix(host, suffix) {
			return false
		}
		ord, ok := ordinalFromPodName(valkey.PodNameFromFQDN(host), sts)
		return ok && ord >= vc.Spec.Replicas
	}
}

// collectSentinelViews reads every Ready Sentinel's view of the master. A
// Sentinel that is down or does not answer is left out, which the callers
// read as "not every Sentinel agrees" and then do nothing.
func (r *ValkeyClusterReconciler) collectSentinelViews(ctx context.Context, vc *cachev1beta1.ValkeyCluster, dialer *clusterDialer) []valkey.SentinelView {
	pods, err := r.listSentinelRolloutPods(ctx, vc)
	if err != nil {
		return nil
	}
	scaledDown := scaledDownDataPod(vc)
	var views []valkey.SentinelView
	for _, p := range pods {
		if !p.ready {
			continue
		}
		c := dialer.dialSentinel(ctx, sentinelPodFQDN(vc, p.ordinal))
		if c == nil {
			continue
		}
		v, err := c.SentinelView(ctx, sentinelMasterName, scaledDown)
		c.Close()
		if err != nil {
			continue
		}
		v.Ordinal = p.ordinal
		views = append(views, v)
	}
	return views
}

// agreedMaster returns the master every Sentinel reports, when all of them are
// up, agree, and see it healthy with no failover in progress.
func agreedMaster(views []valkey.SentinelView, replicas int32) (string, bool) {
	if len(views) == 0 || int32(len(views)) != replicas {
		return "", false
	}
	for _, v := range views {
		if v.Master != views[0].Master || v.Flags != roleMaster {
			return "", false
		}
	}
	return views[0].Master, true
}

// repairSentinelDataPods points a data pod that does not replicate from the
// Sentinels' master back at it. Sentinel only reconfigures replicas it knows,
// and it learns them from the master's INFO: a pod that restarted and joined
// another replica during a rollout (a chain), or one that came back as a
// primary under an address Sentinel never saw, stays that way. With every
// Sentinel agreeing on a healthy master and every data pod Ready, the operator
// sends REPLICAOF (by the master pod's DNS name) and CONFIG REWRITE to one such
// pod per reconcile. It returns true when it changed one, so the caller
// requeues for the next.
func (r *ValkeyClusterReconciler) repairSentinelDataPods(ctx context.Context, vc *cachev1beta1.ValkeyCluster, dialer *clusterDialer, views []valkey.SentinelView) bool {
	master, ok := agreedMaster(views, vc.Spec.Sentinel.Replicas)
	if !ok {
		return false
	}
	pods, err := r.listRolloutPods(ctx, vc)
	if err != nil || int32(len(pods)) != vc.Spec.Replicas {
		return false
	}
	for _, p := range pods {
		if !p.ready {
			return false
		}
	}
	var podList corev1.PodList
	if err := r.List(ctx, &podList, client.InNamespace(vc.Namespace), client.MatchingLabels(labelsFor(vc))); err != nil {
		return false
	}
	sts := statefulSetName(vc)
	byIP := map[string]int32{}
	for i := range podList.Items {
		if ord, ok := ordinalFromPodName(podList.Items[i].Name, sts); ok && podList.Items[i].Status.PodIP != "" {
			byIP[podList.Items[i].Status.PodIP] = ord
		}
	}
	ordinalOf := func(host string) (int32, bool) {
		if ord, ok := byIP[host]; ok {
			return ord, true
		}
		return ordinalFromPodName(valkey.PodNameFromFQDN(host), sts)
	}
	host, _, _ := strings.Cut(master, ":")
	masterOrd, ok := ordinalOf(host)
	if !ok {
		return false
	}
	survey := r.surveyReplication(ctx, vc, dialer)
	if int(masterOrd) >= len(survey) || !survey[masterOrd].reachable || survey[masterOrd].role != roleMaster {
		return false
	}
	port := valkeyClientPort(vc)
	target := podFQDN(vc, podName(vc, masterOrd))
	if i := misplacedDataPod(survey, masterOrd, ordinalOf); i >= 0 {
		s := survey[i]
		log := logf.FromContext(ctx)
		c := dialer.dialData(ctx, s.host, 3*time.Second)
		if c == nil {
			return false
		}
		err := c.ReplicaOf(ctx, target, port)
		if err == nil {
			err = c.ConfigRewrite(ctx)
		}
		c.Close()
		if err != nil {
			log.Error(err, "Could not point data pod at the Sentinels' master", "pod", s.host, "master", target)
			return true
		}
		log.Info("Pointed data pod at the Sentinels' master", "pod", s.host, "role", s.role, "was", s.masterHost, "master", target)
		return true
	}
	return false
}

// misplacedDataPod returns the index in survey of the first reachable data pod
// that is neither the master nor a replica of it, or -1.
func misplacedDataPod(survey []podRole, masterOrd int32, ordinalOf func(string) (int32, bool)) int {
	for i, s := range survey {
		if !s.reachable || s.ordinal == masterOrd {
			continue
		}
		if s.role == roleSlave {
			if ord, ok := ordinalOf(s.masterHost); ok && ord == masterOrd {
				continue
			}
		}
		return i
	}
	return -1
}

// rotateSentinelPassword moves every Sentinel of the cluster from oldPw to
// newPw, in one of three steps run around the data pods' own passes:
//   - "add": the Sentinels accept both passwords (ACL SETUSER default >new);
//   - "switch": they authenticate to the data pods (auth-pass) and to each
//     other (sentinel-pass) with the new one;
//   - "cutover": they drop the old one (ACL SETUSER default resetpass >new).
//
// Sentinel has no CONFIG SET, so requirepass itself cannot change live; the
// ACL rule is what a client is checked against. A Sentinel that restarts
// later reads the new requirepass from the Secret.
func (r *ValkeyClusterReconciler) rotateSentinelPassword(ctx context.Context, vc *cachev1beta1.ValkeyCluster, dialer *clusterDialer, oldPw, newPw, step string) error {
	if vc.Spec.Topology != cachev1beta1.TopologySentinel || vc.Spec.Sentinel == nil {
		return nil
	}
	log := logf.FromContext(ctx)
	for i := int32(0); i < vc.Spec.Sentinel.Replicas; i++ {
		host := sentinelPodFQDN(vc, i)
		c := dialer.dialSentinelWithPassword(ctx, host, oldPw, 5*time.Second)
		if c == nil {
			c = dialer.dialSentinelWithPassword(ctx, host, newPw, 5*time.Second)
		}
		if c == nil {
			return fmt.Errorf("rotate Sentinel %s: unreachable with current or new password", host)
		}
		var err error
		switch step {
		case "add":
			err = c.ACLAddDefaultPassword(ctx, newPw)
		case "switch":
			err = c.SentinelSet(ctx, sentinelMasterName, "auth-pass", newPw)
			if err == nil {
				err = c.SentinelConfigSet(ctx, "sentinel-pass", newPw)
			}
		case "cutover":
			err = c.ACLSetDefaultPassword(ctx, newPw)
		}
		c.Close()
		if err != nil {
			return fmt.Errorf("rotate Sentinel %s (%s): %w", host, step, err)
		}
		log.Info("password rotation: applying to Sentinel", "step", step, "host", host)
	}
	return nil
}

// statefulSetRolling reports whether a StatefulSet has a template change it has
// not fully rolled out yet.
func statefulSetRolling(sts *appsv1.StatefulSet) bool {
	if sts == nil {
		return false
	}
	want := int32(1)
	if sts.Spec.Replicas != nil {
		want = *sts.Spec.Replicas
	}
	st := sts.Status
	return st.ObservedGeneration < sts.Generation || st.UpdateRevision != st.CurrentRevision ||
		st.UpdatedReplicas < want || st.ReadyReplicas < want
}
