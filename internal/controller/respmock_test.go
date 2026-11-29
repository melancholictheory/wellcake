/*
Copyright 2026 The Wellcake Authors.
*/

package controller

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	cachev1beta1 "github.com/melancholictheory/wellcake/api/v1beta1"
	"github.com/melancholictheory/wellcake/internal/valkey"
)

// respMock is a minimal in-process RESP server for unit-testing the operator's
// go-redis wrappers. miniredis is unsuitable here: it implements neither
// REPLICAOF nor ACL SETUSER nor `INFO replication`, which is exactly the
// Valkey-specific surface our failover / ACL code drives. This mock instead
// gives full control — canned INFO/CLUSTER NODES payloads and a recording of
// every command received — so we can assert the wrappers issue the right
// arguments and parse realistic replies, with no external dependency.
type respMock struct {
	ln               net.Listener
	infoReplication  string
	clusterNodes     string
	sentinelMaster   []string   // flat field/value reply to SENTINEL MASTER
	sentinelReplicas [][]string // one flat field/value list per replica, for SENTINEL REPLICAS
	resp3            bool       // answer HELLO 3 like Valkey instead of forcing a RESP2 fallback

	mu       sync.Mutex
	commands [][]string
}

func newRespMock(t *testing.T) *respMock {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	m := &respMock{ln: ln}
	t.Cleanup(func() { _ = ln.Close() })
	go m.serve()
	return m
}

// hostPort returns the mock's address split for dialReplClient.
func (m *respMock) hostPort(t *testing.T) (string, int32) {
	t.Helper()
	host, p, err := net.SplitHostPort(m.ln.Addr().String())
	if err != nil {
		t.Fatalf("split addr: %v", err)
	}
	port, _ := strconv.Atoi(p)
	return host, int32(port)
}

// recorded returns the first recorded command whose head (joined, upper-cased)
// starts with the given prefix, e.g. "REPLICAOF" or "ACL SETUSER".
func (m *respMock) recorded(prefix string) []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, c := range m.commands {
		if strings.HasPrefix(strings.ToUpper(strings.Join(c, " ")), strings.ToUpper(prefix)) {
			return c
		}
	}
	return nil
}

// setInfo changes the INFO reply while the mock is serving.
func (m *respMock) setInfo(info string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.infoReplication = info
}

// commandHeads returns the first two words of each recorded command, in order,
// e.g. "CLIENT PAUSE" or "REPLICAOF r1".
func (m *respMock) commandHeads() []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]string, 0, len(m.commands))
	for _, c := range m.commands {
		out = append(out, strings.ToUpper(strings.Join(c[:min(2, len(c))], " ")))
	}
	return out
}

func (m *respMock) serve() {
	for {
		conn, err := m.ln.Accept()
		if err != nil {
			return
		}
		go m.handle(conn)
	}
}

func (m *respMock) handle(conn net.Conn) {
	defer func() { _ = conn.Close() }()
	r := bufio.NewReader(conn)
	for {
		args, err := readCommand(r)
		if err != nil {
			return
		}
		if len(args) == 0 {
			continue
		}
		m.mu.Lock()
		m.commands = append(m.commands, args)
		m.mu.Unlock()

		switch strings.ToUpper(args[0]) {
		case "HELLO":
			if m.resp3 {
				_, _ = io.WriteString(conn, "%3\r\n$6\r\nserver\r\n$6\r\nvalkey\r\n$5\r\nproto\r\n:3\r\n$4\r\nrole\r\n$6\r\nmaster\r\n")
				continue
			}
			// Force a RESP2 fallback: go-redis tolerates a HELLO error and
			// continues on RESP2, which keeps this mock tiny.
			_, _ = io.WriteString(conn, "-ERR unknown command 'HELLO'\r\n")
		case "PING":
			_, _ = io.WriteString(conn, "+PONG\r\n")
		case "INFO":
			m.mu.Lock()
			info := m.infoReplication
			m.mu.Unlock()
			writeBulk(conn, info)
		case "DBSIZE":
			_, _ = io.WriteString(conn, ":42\r\n")
		case "CLUSTER":
			writeBulk(conn, m.clusterNodes)
		case "SENTINEL":
			if len(args) > 1 && strings.EqualFold(args[1], "MASTER") {
				m.mu.Lock()
				fields := m.sentinelMaster
				m.mu.Unlock()
				_, _ = fmt.Fprintf(conn, "*%d\r\n", len(fields))
				for _, f := range fields {
					writeBulk(conn, f)
				}
				continue
			}
			if len(args) > 1 && strings.EqualFold(args[1], "REPLICAS") {
				m.mu.Lock()
				reps := m.sentinelReplicas
				m.mu.Unlock()
				_, _ = fmt.Fprintf(conn, "*%d\r\n", len(reps))
				for _, rep := range reps {
					_, _ = fmt.Fprintf(conn, "*%d\r\n", len(rep))
					for _, f := range rep {
						writeBulk(conn, f)
					}
				}
				continue
			}
			_, _ = io.WriteString(conn, "+OK\r\n")
		default:
			_, _ = io.WriteString(conn, "+OK\r\n")
		}
	}
}

// readCommand reads one RESP array-of-bulk-strings request (what go-redis sends).
func readCommand(r *bufio.Reader) ([]string, error) {
	line, err := r.ReadString('\n')
	if err != nil {
		return nil, err
	}
	line = strings.TrimRight(line, "\r\n")
	if line == "" || line[0] != '*' {
		return nil, fmt.Errorf("expected array, got %q", line)
	}
	n, err := strconv.Atoi(line[1:])
	if err != nil {
		return nil, err
	}
	args := make([]string, 0, n)
	for range n {
		hdr, err := r.ReadString('\n')
		if err != nil {
			return nil, err
		}
		hdr = strings.TrimRight(hdr, "\r\n")
		if hdr == "" || hdr[0] != '$' {
			return nil, fmt.Errorf("expected bulk, got %q", hdr)
		}
		l, err := strconv.Atoi(hdr[1:])
		if err != nil {
			return nil, err
		}
		buf := make([]byte, l+2) // payload + CRLF
		if _, err := io.ReadFull(r, buf); err != nil {
			return nil, err
		}
		args = append(args, string(buf[:l]))
	}
	return args, nil
}

func writeBulk(conn net.Conn, s string) {
	_, _ = io.WriteString(conn, fmt.Sprintf("$%d\r\n%s\r\n", len(s), s))
}

// --- tests ---

func dialMock(host string, port int32) *valkey.Client {
	return valkey.Dial(context.Background(), host, port, valkey.DialOptions{Timeout: 2 * time.Second})
}

func TestReplClientInfoParsing(t *testing.T) {
	m := newRespMock(t)
	m.infoReplication = "# Replication\r\nrole:slave\r\nmaster_host:web-0.web-headless.ns.svc\r\nmaster_port:6379\r\nmaster_link_status:up\r\nslave_repl_offset:12345\r\n"
	host, port := m.hostPort(t)

	c := dialMock(host, port)
	if c == nil {
		t.Fatal("valkey.Dial returned nil (ping failed against mock)")
	}
	defer c.Close()

	info, err := c.Info(context.Background())
	if err != nil {
		t.Fatalf("info: %v", err)
	}
	if info["role"] != "slave" || info["master_link_status"] != "up" || info["slave_repl_offset"] != "12345" {
		t.Errorf("parsed INFO replication = %v", info)
	}
}

// Valkey has no CLIENT MAINT_NOTIFICATIONS: go-redis must not send it on a RESP3
// connection, or every dial adds an "unknown subcommand" to the server's
// errorstat_ERR.
func TestDialReplClientSkipsMaintNotifications(t *testing.T) {
	m := newRespMock(t)
	m.resp3 = true
	host, port := m.hostPort(t)

	c := dialMock(host, port)
	if c == nil {
		t.Fatal("valkey.Dial returned nil (ping failed against mock)")
	}
	defer c.Close()

	if m.recorded("HELLO 3") == nil {
		t.Fatalf("HELLO 3 not issued, the test no longer covers RESP3; recorded: %v", m.commandHeads())
	}
	if got := m.recorded("CLIENT MAINT_NOTIFICATIONS"); got != nil {
		t.Errorf("CLIENT MAINT_NOTIFICATIONS issued: %v", got)
	}
}

func TestReplClientReplicaOf(t *testing.T) {
	m := newRespMock(t)
	host, port := m.hostPort(t)
	c := dialMock(host, port)
	if c == nil {
		t.Fatal("dial nil")
	}
	defer c.Close()

	if err := c.ReplicaOf(context.Background(), "primary.host", 6380); err != nil {
		t.Fatalf("replicaOf: %v", err)
	}
	if got := m.recorded("REPLICAOF"); len(got) != 3 || got[1] != "primary.host" || got[2] != "6380" {
		t.Errorf("REPLICAOF args = %v, want [REPLICAOF primary.host 6380]", got)
	}

	if err := c.ReplicaOfNoOne(context.Background()); err != nil {
		t.Fatalf("replicaOfNoOne: %v", err)
	}
	if got := m.recorded("REPLICAOF NO ONE"); got == nil {
		t.Errorf("REPLICAOF NO ONE not issued; recorded: %v", m.commands)
	}
}

func TestApplyACLUserCommand(t *testing.T) {
	tests := []struct {
		name     string
		user     cachev1beta1.ValkeyACLUser
		password string
		wantTail []string // expected tokens after "ACL SETUSER <name> reset"
	}{
		{
			name:     "with rules and password",
			user:     cachev1beta1.ValkeyACLUser{Name: "alice", Rules: "on ~* +@read"},
			password: "pw",
			wantTail: []string{"on", "~*", "+@read", ">pw"},
		},
		{
			name:     "no password -> nopass",
			user:     cachev1beta1.ValkeyACLUser{Name: "bob", Rules: "on ~*"},
			password: "",
			wantTail: []string{"on", "~*", "nopass"},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			m := newRespMock(t)
			host, port := m.hostPort(t)
			c := dialMock(host, port)
			if c == nil {
				t.Fatal("dial nil")
			}
			defer c.Close()

			if err := c.ACLSetUser(context.Background(), tc.user.Name, tc.user.Rules, tc.password); err != nil {
				t.Fatalf("ACLSetUser: %v", err)
			}
			got := m.recorded("ACL SETUSER")
			if got == nil {
				t.Fatalf("ACL SETUSER not issued; recorded: %v", m.commands)
			}
			// Always: ACL SETUSER <name> reset ...
			want := append([]string{"ACL", "SETUSER", tc.user.Name, "reset"}, tc.wantTail...)
			if strings.Join(got, " ") != strings.Join(want, " ") {
				t.Errorf("ACL SETUSER args =\n  %v\nwant\n  %v", got, want)
			}
		})
	}
}

func TestReplClientClusterNodes(t *testing.T) {
	m := newRespMock(t)
	m.clusterNodes = "id1 10.0.0.1:6379@16379 myself,master - 0 0 1 connected 0-5460\n"
	host, port := m.hostPort(t)
	c := dialMock(host, port)
	if c == nil {
		t.Fatal("dial nil")
	}
	defer c.Close()

	raw, err := c.ClusterNodes(context.Background())
	if err != nil {
		t.Fatalf("clusterNodes: %v", err)
	}
	if !strings.Contains(raw, "myself,master") {
		t.Errorf("clusterNodes raw = %q", raw)
	}
}

// TestSurveyAndFailoverWithMockDialer exercises surveyReplication and
// reconcileFailover end-to-end against in-process RESP mocks via ValkeyDialer:
// when pod-0 is unreachable past the failover debounce, pod-2 (highest offset)
// is promoted and pod-1 is retargeted to it.
func TestSurveyAndFailoverWithMockDialer(t *testing.T) {
	scheme := newTestScheme(t)
	past := metav1.NewTime(time.Now().Add(-failoverDownAfter - time.Second))
	vc := &cachev1beta1.ValkeyCluster{
		ObjectMeta: metav1.ObjectMeta{Name: "rf", Namespace: "ns"},
		Spec: cachev1beta1.ValkeyClusterSpec{
			Topology: cachev1beta1.TopologyReplication,
			Replicas: 3,
		},
		Status: cachev1beta1.ValkeyClusterStatus{
			Primary:          "rf-0",
			PrimaryDownSince: &past,
		},
	}

	r1 := newRespMock(t)
	r1.setInfo("role:slave\r\nmaster_host:rf-0.rf-headless.ns.svc.cluster.local\r\nmaster_port:6379\r\nmaster_link_status:down\r\nslave_repl_offset:100\r\n")
	r2 := newRespMock(t)
	r2.setInfo("role:slave\r\nmaster_host:rf-0.rf-headless.ns.svc.cluster.local\r\nmaster_port:6379\r\nmaster_link_status:down\r\nslave_repl_offset:500\r\n")

	byHost := map[string]*respMock{
		"rf-1.rf-headless.ns.svc.cluster.local": r1,
		"rf-2.rf-headless.ns.svc.cluster.local": r2,
	}

	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(vc).
		WithStatusSubresource(&cachev1beta1.ValkeyCluster{}).Build()
	r := &ValkeyClusterReconciler{
		Client: c,
		Scheme: scheme,
		ValkeyDialer: func(ctx context.Context, host string, _ int32, opts valkey.DialOptions) *valkey.Client {
			m, ok := byHost[host]
			if !ok {
				return nil
			}
			h, p := m.hostPort(t)
			return valkey.Dial(ctx, h, p, opts)
		},
	}

	ctx := context.Background()
	dialer := r.newClusterDialer(ctx, vc, "")
	survey := r.surveyReplication(ctx, vc, dialer)
	if survey[0].reachable || !survey[1].reachable || !survey[2].reachable {
		t.Fatalf("unexpected reachability: %+v", survey)
	}
	if survey[2].offset != 500 || survey[2].keys != 42 {
		t.Fatalf("unexpected survey[2]: %+v", survey[2])
	}

	newPrimary := r.reconcileFailover(ctx, vc, dialer, survey)
	if newPrimary != "rf-2" {
		t.Fatalf("newPrimary = %q, want rf-2", newPrimary)
	}
	if got := r2.recorded("REPLICAOF NO ONE"); got == nil {
		t.Errorf("rf-2 did not receive REPLICAOF NO ONE; commands=%v", r2.commands)
	}
	if got := r1.recorded("REPLICAOF rf-2.rf-headless.ns.svc.cluster.local 6379"); got == nil {
		t.Errorf("rf-1 was not retargeted to rf-2; commands=%v", r1.commands)
	}
}
