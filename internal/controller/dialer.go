/*
Copyright 2026 The Wellcake Authors.
*/

package controller

import (
	"context"
	"crypto/tls"
	"time"

	cachev1beta1 "github.com/melancholictheory/wellcake/api/v1beta1"
	"github.com/melancholictheory/wellcake/internal/valkey"
)

// clusterDialer bundles the per-reconcile connection settings (password, TLS,
// mTLS client cert loaded once per reconcile, and dialer implementation) so
// loops over pods never re-fetch the uncached TLS Secret on every iteration.
type clusterDialer struct {
	vc         *cachev1beta1.ValkeyCluster
	password   string
	clientCert *tls.Certificate
	dial       valkey.Dialer
}

func (r *ValkeyClusterReconciler) valkeyDialer() valkey.Dialer {
	if r.ValkeyDialer != nil {
		return r.ValkeyDialer
	}
	return valkey.Dial
}

func (r *ValkeyACLReconciler) valkeyDialer() valkey.Dialer {
	if r.ValkeyDialer != nil {
		return r.ValkeyDialer
	}
	return valkey.Dial
}

func (r *ValkeyClusterReconciler) newClusterDialer(ctx context.Context, vc *cachev1beta1.ValkeyCluster, password string) *clusterDialer {
	return &clusterDialer{
		vc:         vc,
		password:   password,
		clientCert: loadMTLSClientCert(ctx, r, vc),
		dial:       r.valkeyDialer(),
	}
}

func (d *clusterDialer) dialData(ctx context.Context, host string, timeout time.Duration) *valkey.Client {
	return d.dialDataWithPassword(ctx, host, d.password, timeout)
}

func (d *clusterDialer) dialDataWithPassword(ctx context.Context, host, password string, timeout time.Duration) *valkey.Client {
	return d.dial(ctx, host, valkeyClientPort(d.vc), valkey.DialOptions{
		Password:   password,
		UseTLS:     tlsEnabled(d.vc),
		ClientCert: d.clientCert,
		Timeout:    timeout,
	})
}

const sentinelDialTimeout = 3 * time.Second

func (d *clusterDialer) dialSentinel(ctx context.Context, host string) *valkey.Client {
	return d.dialSentinelWithPassword(ctx, host, d.password, sentinelDialTimeout)
}

func (d *clusterDialer) dialSentinelWithPassword(ctx context.Context, host, password string, timeout time.Duration) *valkey.Client {
	return d.dial(ctx, host, sentinelListenPort(d.vc), valkey.DialOptions{
		Password:   password,
		UseTLS:     tlsEnabled(d.vc),
		ClientCert: d.clientCert,
		Timeout:    timeout,
	})
}
