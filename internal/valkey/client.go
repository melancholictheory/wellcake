/*
Copyright 2026 The Wellcake Authors.
*/

// Package valkey provides a thin, operator-oriented Valkey client and parsers
// for INFO, CLUSTER NODES/INFO, and Sentinel responses.
package valkey

import (
	"context"
	"crypto/tls"
	"fmt"
	"net"
	"strconv"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/redis/go-redis/v9/maintnotifications"
)

// DialOptions configures a single connection attempt to a Valkey or Sentinel pod.
type DialOptions struct {
	Password   string
	UseTLS     bool
	ClientCert *tls.Certificate
	Timeout    time.Duration
}

// Dialer opens a connected, PING-verified Client to host:port, returning nil if
// the target cannot be reached within opts.Timeout. Exposed as a function type
// so controllers accept a mock or in-process RESP server in unit tests.
type Dialer func(ctx context.Context, host string, port int32, opts DialOptions) *Client

// Client is a thin wrapper around go-redis with operator-friendly timeouts and
// typed helpers for replication, cluster, ACL, config, and Sentinel commands.
type Client struct {
	rdb  *redis.Client
	host string
	port int32
}

// Dial opens a connection to a single Valkey or Sentinel pod and verifies it
// with PING. Returns nil if the pod cannot be reached within opts.Timeout.
func Dial(ctx context.Context, host string, port int32, opts DialOptions) *Client {
	redisOpts := &redis.Options{
		Addr:         net.JoinHostPort(host, strconv.Itoa(int(port))),
		Password:     opts.Password,
		DialTimeout:  opts.Timeout,
		ReadTimeout:  opts.Timeout,
		WriteTimeout: opts.Timeout,
		// Valkey has no CLIENT MAINT_NOTIFICATIONS (a Redis Cloud/Enterprise
		// feature). go-redis tries it on every RESP3 connection by default, which
		// adds an "unknown subcommand" to errorstat_ERR on each dial.
		MaintNotificationsConfig: &maintnotifications.Config{Mode: maintnotifications.ModeDisabled},
	}
	if opts.UseTLS {
		// Pod identity is already enforced by ServiceAccount RBAC and
		// NetworkPolicy; short-lived operator dials skip hostname verification.
		redisOpts.TLSConfig = &tls.Config{InsecureSkipVerify: true} // #nosec G402 — see comment above
		// Under mutual TLS (tls-auth-clients yes) the server rejects a handshake
		// with no client cert, so present the cluster cert when one is supplied.
		if opts.ClientCert != nil {
			redisOpts.TLSConfig.Certificates = []tls.Certificate{*opts.ClientCert}
		}
	}
	rdb := redis.NewClient(redisOpts)
	pingCtx, cancel := context.WithTimeout(ctx, opts.Timeout)
	defer cancel()
	if err := rdb.Ping(pingCtx).Err(); err != nil {
		_ = rdb.Close()
		return nil
	}
	return &Client{rdb: rdb, host: host, port: port}
}

// Close closes the underlying go-redis client. Safe to call on a nil receiver.
func (c *Client) Close() {
	if c != nil && c.rdb != nil {
		_ = c.rdb.Close()
	}
}

// Host returns the host this client dialed.
func (c *Client) Host() string { return c.host }

// Port returns the TCP port this client dialed.
func (c *Client) Port() int32 { return c.port }

// Info parses `INFO replication` into a key/value map.
func (c *Client) Info(ctx context.Context) (map[string]string, error) {
	return c.InfoSection(ctx, "replication")
}

// InfoSection parses an arbitrary `INFO <section>` into a flat key/value map.
func (c *Client) InfoSection(ctx context.Context, section string) (map[string]string, error) {
	res, err := c.rdb.Info(ctx, section).Result()
	if err != nil {
		return nil, err
	}
	return ParseInfo(res), nil
}

// DBSize returns the number of keys (DBSIZE) in the current database.
func (c *Client) DBSize(ctx context.Context) (int64, error) {
	return c.rdb.DBSize(ctx).Result()
}

// ReplicaOfNoOne promotes this node to standalone primary (`REPLICAOF NO ONE`).
func (c *Client) ReplicaOfNoOne(ctx context.Context) error {
	return c.rdb.Do(ctx, "REPLICAOF", "NO", "ONE").Err()
}

// ReplicaOf points this node to replicate from host:port.
func (c *Client) ReplicaOf(ctx context.Context, host string, port int32) error {
	return c.rdb.Do(ctx, "REPLICAOF", host, strconv.Itoa(int(port))).Err()
}

// ConfigSet applies a live `CONFIG SET <param> <value>`.
func (c *Client) ConfigSet(ctx context.Context, param, value string) error {
	return c.rdb.Do(ctx, "CONFIG", "SET", param, value).Err()
}

// ConfigRewrite persists live config changes via `CONFIG REWRITE`.
func (c *Client) ConfigRewrite(ctx context.Context) error {
	return c.rdb.Do(ctx, "CONFIG", "REWRITE").Err()
}

// ACLSetDefaultPassword replaces the `default` ACL user's password in place
// while preserving its rules (`ACL SETUSER default resetpass >pw`).
func (c *Client) ACLSetDefaultPassword(ctx context.Context, password string) error {
	return c.rdb.Do(ctx, "ACL", "SETUSER", "default", "resetpass", ">"+password).Err()
}

// ACLAddDefaultPassword adds a password to the `default` ACL user without
// removing existing passwords (`ACL SETUSER default >pw`).
func (c *Client) ACLAddDefaultPassword(ctx context.Context, password string) error {
	return c.rdb.Do(ctx, "ACL", "SETUSER", "default", ">"+password).Err()
}

// ACLSetManagedUser re-keys an operator-managed non-default user (replication
// or Sentinel identity). When additive is true, the existing password stays
// valid alongside the new one; when false, old passwords are dropped.
func (c *Client) ACLSetManagedUser(ctx context.Context, name, rules, password string, additive bool) error {
	args := []any{"ACL", "SETUSER", name, "on"}
	if !additive {
		args = append(args, "resetpass")
	}
	args = append(args, ">"+password)
	for tok := range strings.FieldsSeq(rules) {
		args = append(args, tok)
	}
	return c.rdb.Do(ctx, args...).Err()
}

// ACLSetUser declaratively resets and configures an ACL user (`ACL SETUSER <name> reset ...`).
func (c *Client) ACLSetUser(ctx context.Context, name, rules, password string) error {
	args := []any{"ACL", "SETUSER", name, "reset"}
	if rules != "" {
		for tok := range strings.FieldsSeq(rules) {
			args = append(args, tok)
		}
	}
	if password != "" {
		args = append(args, ">"+password)
	} else {
		args = append(args, "nopass")
	}
	return c.rdb.Do(ctx, args...).Err()
}

// ACLDelUser removes an ACL user (`ACL DELUSER <name>`).
func (c *Client) ACLDelUser(ctx context.Context, name string) error {
	return c.rdb.Do(ctx, "ACL", "DELUSER", name).Err()
}

// ACLSave persists the in-memory ACL table to the configured aclfile.
func (c *Client) ACLSave(ctx context.Context) error {
	return c.rdb.Do(ctx, "ACL", "SAVE").Err()
}

// ClientPauseWrite pauses write commands (`CLIENT PAUSE <ms> WRITE`) for timeout.
func (c *Client) ClientPauseWrite(ctx context.Context, timeout time.Duration) error {
	return c.rdb.Do(ctx, "CLIENT", "PAUSE", strconv.FormatInt(timeout.Milliseconds(), 10), "WRITE").Err()
}

// ClientUnpause lifts an active `CLIENT PAUSE`.
func (c *Client) ClientUnpause(ctx context.Context) error {
	return c.rdb.Do(ctx, "CLIENT", "UNPAUSE").Err()
}

// ClusterNodes returns the raw text output of `CLUSTER NODES`.
func (c *Client) ClusterNodes(ctx context.Context) (string, error) {
	return c.rdb.Do(ctx, "CLUSTER", "NODES").Text()
}

// ClusterInfoMap parses `CLUSTER INFO` into a flat key/value map.
func (c *Client) ClusterInfoMap(ctx context.Context) (map[string]string, error) {
	res, err := c.rdb.Do(ctx, "CLUSTER", "INFO").Text()
	if err != nil {
		return nil, err
	}
	return ParseInfo(res), nil
}

// ClusterFailover issues graceful `CLUSTER FAILOVER` on a replica.
func (c *Client) ClusterFailover(ctx context.Context) error {
	return c.rdb.Do(ctx, "CLUSTER", "FAILOVER").Err()
}

// ClusterFailoverTakeover issues `CLUSTER FAILOVER TAKEOVER` on a replica
// without requiring master quorum authorization.
func (c *Client) ClusterFailoverTakeover(ctx context.Context) error {
	return c.rdb.Do(ctx, "CLUSTER", "FAILOVER", "TAKEOVER").Err()
}

// SentinelFailover requests a Sentinel-arbitrated failover (`SENTINEL FAILOVER <name>`).
func (c *Client) SentinelFailover(ctx context.Context, masterName string) error {
	return c.rdb.Do(ctx, "SENTINEL", "FAILOVER", masterName).Err()
}

// SentinelMaster returns `SENTINEL MASTER <name>` as a field -> value map.
func (c *Client) SentinelMaster(ctx context.Context, name string) (map[string]string, error) {
	res, err := c.rdb.Do(ctx, "SENTINEL", "MASTER", name).Result()
	if err != nil {
		return nil, err
	}
	return ParseSentinelMaster(res)
}

// SentinelSet issues `SENTINEL SET <name> <option> <value>...`.
func (c *Client) SentinelSet(ctx context.Context, name string, optionValues ...string) error {
	args := make([]any, 0, 3+len(optionValues))
	args = append(args, "SENTINEL", "SET", name)
	for _, s := range optionValues {
		args = append(args, s)
	}
	return c.rdb.Do(ctx, args...).Err()
}

// SentinelConfigSet issues `SENTINEL CONFIG SET <param> <value>`.
func (c *Client) SentinelConfigSet(ctx context.Context, param, value string) error {
	return c.rdb.Do(ctx, "SENTINEL", "CONFIG", "SET", param, value).Err()
}

// SentinelReset issues `SENTINEL RESET <name>`.
func (c *Client) SentinelReset(ctx context.Context, name string) error {
	return c.rdb.Do(ctx, "SENTINEL", "RESET", name).Err()
}

// SentinelView reads `SENTINEL MASTER` and `SENTINEL REPLICAS` for one master
// and counts stale replica entries (recorded by IP or scaled down).
func (c *Client) SentinelView(ctx context.Context, name string, scaledDown func(host string) bool) (SentinelView, error) {
	m, err := c.SentinelMaster(ctx, name)
	if err != nil {
		return SentinelView{}, err
	}
	others, _ := strconv.Atoi(m["num-other-sentinels"])
	v := SentinelView{Master: m["ip"] + ":" + m["port"], Flags: m["flags"], OtherSentinels: others}
	res, err := c.rdb.Do(ctx, "SENTINEL", "REPLICAS", name).Result()
	if err != nil {
		return SentinelView{}, err
	}
	list, ok := res.([]any)
	if !ok {
		return SentinelView{}, fmt.Errorf("unexpected SENTINEL REPLICAS reply type %T", res)
	}
	for _, e := range list {
		rep, err := ParseSentinelMaster(e)
		if err != nil {
			return SentinelView{}, err
		}
		if strings.Contains(rep["flags"], "s_down") && (net.ParseIP(rep["ip"]) != nil || scaledDown(rep["ip"])) {
			v.StaleReplicas++
		}
	}
	return v, nil
}
