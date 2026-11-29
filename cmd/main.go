/*
Copyright 2026 The Wellcake Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package main

import (
	"crypto/tls"
	"flag"
	"os"
	"strings"

	// Import all Kubernetes client auth plugins (e.g. Azure, GCP, OIDC, etc.)
	// to ensure that exec-entrypoint and run can make use of them.
	_ "k8s.io/client-go/plugin/pkg/client/auth"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	"sigs.k8s.io/controller-runtime/pkg/metrics/filters"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"
	"sigs.k8s.io/controller-runtime/pkg/webhook"

	cachev1alpha1 "github.com/melancholictheory/wellcake/api/v1alpha1"
	cachev1beta1 "github.com/melancholictheory/wellcake/api/v1beta1"
	"github.com/melancholictheory/wellcake/internal/controller"
	webhookv1beta1 "github.com/melancholictheory/wellcake/internal/webhook/v1beta1"
	// +kubebuilder:scaffold:imports
)

var (
	scheme   = runtime.NewScheme()
	setupLog = ctrl.Log.WithName("setup")
)

func init() {
	utilruntime.Must(clientgoscheme.AddToScheme(scheme))

	// Both API versions are registered: v1beta1 is the storage/hub version the
	// controller reconciles; v1alpha1 is the served spoke, present so the
	// conversion webhook can convert between them.
	utilruntime.Must(cachev1alpha1.AddToScheme(scheme))
	utilruntime.Must(cachev1beta1.AddToScheme(scheme))
	// +kubebuilder:scaffold:scheme
}

// watchNamespaces parses a WATCH_NAMESPACE value (comma-separated list) into
// the cache.Options.DefaultNamespaces map that scopes the manager cache. An
// empty or whitespace-only value yields nil, which leaves the manager
// cluster-scoped (watching all namespaces) — the default.
func watchNamespaces(raw string) map[string]cache.Config {
	out := map[string]cache.Config{}
	for ns := range strings.SplitSeq(raw, ",") {
		if ns = strings.TrimSpace(ns); ns != "" {
			out[ns] = cache.Config{}
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

type managerConfig struct {
	metricsAddr             string
	metricsCertPath         string
	metricsCertName         string
	metricsCertKey          string
	webhookCertPath         string
	webhookCertName         string
	webhookCertKey          string
	enableLeaderElection    bool
	probeAddr               string
	secureMetrics           bool
	enableHTTP2             bool
	maxConcurrentReconciles int
}

func parseFlags() (managerConfig, zap.Options) {
	var cfg managerConfig
	flag.StringVar(&cfg.metricsAddr, "metrics-bind-address", "0", "The address the metrics endpoint binds to. "+
		"Use :8443 for HTTPS or :8080 for HTTP, or leave as 0 to disable the metrics service.")
	flag.StringVar(&cfg.probeAddr, "health-probe-bind-address", ":8081", "The address the probe endpoint binds to.")
	flag.BoolVar(&cfg.enableLeaderElection, "leader-elect", false,
		"Enable leader election for controller manager. "+
			"Enabling this will ensure there is only one active controller manager.")
	flag.BoolVar(&cfg.secureMetrics, "metrics-secure", true,
		"If set, the metrics endpoint is served securely via HTTPS. Use --metrics-secure=false to use HTTP instead.")
	flag.StringVar(&cfg.webhookCertPath, "webhook-cert-path", "", "The directory that contains the webhook certificate.")
	flag.StringVar(&cfg.webhookCertName, "webhook-cert-name", "tls.crt", "The name of the webhook certificate file.")
	flag.StringVar(&cfg.webhookCertKey, "webhook-cert-key", "tls.key", "The name of the webhook key file.")
	flag.StringVar(&cfg.metricsCertPath, "metrics-cert-path", "",
		"The directory that contains the metrics server certificate.")
	flag.StringVar(&cfg.metricsCertName, "metrics-cert-name", "tls.crt",
		"The name of the metrics server certificate file.")
	flag.StringVar(&cfg.metricsCertKey, "metrics-cert-key", "tls.key", "The name of the metrics server key file.")
	flag.BoolVar(&cfg.enableHTTP2, "enable-http2", false,
		"If set, HTTP/2 will be enabled for the metrics and webhook servers")
	flag.IntVar(&cfg.maxConcurrentReconciles, "max-concurrent-reconciles", 1,
		"Max ValkeyClusters reconciled in parallel (different objects only; the same "+
			"object is never reconciled concurrently). Raise for large fleets — the "+
			"default 1 serialises all CRs (see design-review Q3/SC2).")
	zapOpts := zap.Options{Development: true}
	zapOpts.BindFlags(flag.CommandLine)
	flag.Parse()
	return cfg, zapOpts
}

func buildTLSOptions(enableHTTP2 bool) []func(*tls.Config) {
	if enableHTTP2 {
		return nil
	}
	// Disable HTTP/2 by default to mitigate Stream Cancellation and Rapid Reset CVEs
	// (GHSA-qppj-fm5r-hxr3, GHSA-4374-p667-p6c8).
	return []func(*tls.Config){func(c *tls.Config) {
		setupLog.Info("Disabling HTTP/2")
		c.NextProtos = []string{"http/1.1"}
	}}
}

func buildWebhookServer(cfg managerConfig, tlsOpts []func(*tls.Config)) webhook.Server {
	opts := webhook.Options{TLSOpts: tlsOpts}
	if len(cfg.webhookCertPath) > 0 {
		setupLog.Info("Initializing webhook certificate watcher using provided certificates",
			"webhook-cert-path", cfg.webhookCertPath,
			"webhook-cert-name", cfg.webhookCertName,
			"webhook-cert-key", cfg.webhookCertKey)
		opts.CertDir = cfg.webhookCertPath
		opts.CertName = cfg.webhookCertName
		opts.KeyName = cfg.webhookCertKey
	}
	return webhook.NewServer(opts)
}

func buildMetricsOptions(cfg managerConfig, tlsOpts []func(*tls.Config)) metricsserver.Options {
	opts := metricsserver.Options{
		BindAddress:   cfg.metricsAddr,
		SecureServing: cfg.secureMetrics,
		TLSOpts:       tlsOpts,
	}
	if cfg.secureMetrics {
		opts.FilterProvider = filters.WithAuthenticationAndAuthorization
	}
	if len(cfg.metricsCertPath) > 0 {
		setupLog.Info("Initializing metrics certificate watcher using provided certificates",
			"metrics-cert-path", cfg.metricsCertPath,
			"metrics-cert-name", cfg.metricsCertName,
			"metrics-cert-key", cfg.metricsCertKey)
		opts.CertDir = cfg.metricsCertPath
		opts.CertName = cfg.metricsCertName
		opts.KeyName = cfg.metricsCertKey
	}
	return opts
}

func main() {
	cfg, zapOpts := parseFlags()
	ctrl.SetLogger(zap.New(zap.UseFlagOptions(&zapOpts)))

	tlsOpts := buildTLSOptions(cfg.enableHTTP2)
	webhookServer := buildWebhookServer(cfg, tlsOpts)
	metricsServerOptions := buildMetricsOptions(cfg, tlsOpts)

	// WATCH_NAMESPACE (comma-separated) scopes the manager cache — and thus
	// every controller's watch — to the listed namespaces. Empty/unset leaves
	// the operator cluster-scoped (all namespaces). Pair with rbac.scope in the
	// chart so the ServiceAccount only gets namespaced RBAC.
	watchNS := watchNamespaces(os.Getenv("WATCH_NAMESPACE"))
	if len(watchNS) > 0 {
		names := make([]string, 0, len(watchNS))
		for ns := range watchNS {
			names = append(names, ns)
		}
		setupLog.Info("restricting watch to namespaces", "namespaces", names)
	}

	mgr, err := ctrl.NewManager(ctrl.GetConfigOrDie(), ctrl.Options{
		Scheme:                 scheme,
		Metrics:                metricsServerOptions,
		WebhookServer:          webhookServer,
		HealthProbeBindAddress: cfg.probeAddr,
		Cache: cache.Options{
			DefaultNamespaces: watchNS,
			ByObject:          controller.ManagedObjectCache(),
		},
		Client: client.Options{
			// Secret watches cache metadata only. Bypass the cache for typed
			// reads so their first Get cannot start a full Secret informer.
			Cache: &client.CacheOptions{DisableFor: []client.Object{&corev1.Secret{}}},
		},
		LeaderElection:   cfg.enableLeaderElection,
		LeaderElectionID: "1e0a58e3.wellcake.io",
	})
	if err != nil {
		setupLog.Error(err, "Failed to start manager")
		os.Exit(1)
	}

	if err := (&controller.ValkeyClusterReconciler{
		Client:                  controller.WithManagedCacheFallback(mgr.GetClient(), mgr.GetAPIReader()),
		APIReader:               mgr.GetAPIReader(),
		Scheme:                  mgr.GetScheme(),
		MaxConcurrentReconciles: cfg.maxConcurrentReconciles,
	}).SetupWithManager(mgr); err != nil {
		setupLog.Error(err, "Failed to create controller", "controller", "valkeycluster")
		os.Exit(1)
	}
	if err := (&controller.ValkeyACLReconciler{
		Client: mgr.GetClient(),
		Scheme: mgr.GetScheme(),
	}).SetupWithManager(mgr); err != nil {
		setupLog.Error(err, "Failed to create controller", "controller", "valkeyacl")
		os.Exit(1)
	}
	if os.Getenv("ENABLE_WEBHOOKS") != "false" {
		if err := webhookv1beta1.SetupValkeyClusterWebhookWithManager(mgr); err != nil {
			setupLog.Error(err, "Failed to create webhook", "webhook", "ValkeyCluster")
			os.Exit(1)
		}
		if err := webhookv1beta1.SetupValkeyACLWebhookWithManager(mgr); err != nil {
			setupLog.Error(err, "Failed to create webhook", "webhook", "ValkeyACL")
			os.Exit(1)
		}
	}
	// +kubebuilder:scaffold:builder

	if err := mgr.AddHealthzCheck("healthz", healthz.Ping); err != nil {
		setupLog.Error(err, "Failed to set up health check")
		os.Exit(1)
	}
	if err := mgr.AddReadyzCheck("readyz", healthz.Ping); err != nil {
		setupLog.Error(err, "Failed to set up ready check")
		os.Exit(1)
	}

	setupLog.Info("Starting manager")
	if err := mgr.Start(ctrl.SetupSignalHandler()); err != nil {
		setupLog.Error(err, "Failed to run manager")
		os.Exit(1)
	}
}
