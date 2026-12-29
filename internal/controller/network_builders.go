/*
Copyright 2026 The Wellcake Authors.
*/

package controller

import (
	cachev1beta1 "github.com/melancholictheory/wellcake/api/v1beta1"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	policyv1 "k8s.io/api/policy/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/utils/ptr"
)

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

func buildPDB(vc *cachev1beta1.ValkeyCluster) *policyv1.PodDisruptionBudget {
	maxU := intstr.FromInt(1)
	pdb := &policyv1.PodDisruptionBudget{
		ObjectMeta: metav1.ObjectMeta{
			Name:      vc.Name + "-pdb",
			Namespace: vc.Namespace,
			Labels:    labelsFor(vc),
		},
		Spec: policyv1.PodDisruptionBudgetSpec{
			Selector: &metav1.LabelSelector{
				MatchLabels: labelsFor(vc),
				// Job pods (backup, restore, Cluster bootstrap/scale/reshard) carry
				// the same labels. A PDB that selects a pod whose controller has no
				// scale subresource fails to sync and allows no eviction at all, so
				// keep to StatefulSet pods: the StatefulSet controller sets this label
				// on every pod it creates.
				MatchExpressions: []metav1.LabelSelectorRequirement{{
					Key: appsv1.StatefulSetPodNameLabel, Operator: metav1.LabelSelectorOpExists,
				}},
			},
			MaxUnavailable: &maxU,
		},
	}
	if names := sentinelPodNames(vc); vc.Spec.Topology == cachev1beta1.TopologySentinel && len(names) > 0 {
		// The Sentinel pods carry the same labels as the data pods (and the
		// StatefulSet selectors are immutable), so leave them out by pod name.
		// They get their own budget from buildSentinelPDB.
		pdb.Spec.Selector.MatchExpressions = append(pdb.Spec.Selector.MatchExpressions, metav1.LabelSelectorRequirement{
			Key: appsv1.StatefulSetPodNameLabel, Operator: metav1.LabelSelectorOpNotIn, Values: names,
		})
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
