/*
Copyright 2026 The Wellcake Authors.
*/

package controller

import (
	"context"
	"crypto/sha256"
	"fmt"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	policyv1 "k8s.io/api/policy/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	cachev1beta1 "github.com/melancholictheory/wellcake/api/v1beta1"
	"github.com/melancholictheory/wellcake/internal/valkey"
)

// minimalCR returns a CR pre-populated with the same defaults the API
// machinery would apply, so test cases focus on what they're actually
// changing.
func minimalCR() *cachev1beta1.ValkeyCluster {
	return &cachev1beta1.ValkeyCluster{
		ObjectMeta: metav1.ObjectMeta{Name: "test", Namespace: "ns"},
		Spec: cachev1beta1.ValkeyClusterSpec{
			Topology:        cachev1beta1.TopologyReplication,
			Profile:         cachev1beta1.ProfileCache,
			Image:           "valkey/valkey:8.0",
			ImagePullPolicy: corev1.PullIfNotPresent,
			Replicas:        3,
		},
	}
}

func TestTLSValkeyProbesPingOverTLS(t *testing.T) {
	vc := minimalCR()
	vc.Spec.TLS = &cachev1beta1.TLSSpec{Enabled: true}
	vc.Spec.Auth = &cachev1beta1.AuthSpec{Enabled: new(true)}

	container := buildStatefulSet(vc, "", false).Spec.Template.Spec.Containers[0]
	// Liveness PINGs, readiness reads INFO (see TestDataReadinessProbe); both on
	// the TLS port.
	for name, c := range map[string]struct {
		probe *corev1.Probe
		cmd   string
	}{
		"readiness": {container.ReadinessProbe, "INFO persistence replication"},
		"liveness":  {container.LivenessProbe, "PING"},
	} {
		probe := c.probe
		if probe == nil || probe.Exec == nil {
			t.Errorf("%s probe = %+v, want an exec probe", name, probe)
			continue
		}
		command := strings.Join(probe.Exec.Command, " ")
		// The TLS port, not valkey-cli's default 6379 (closed with TLS on), and
		// no certificate verification, so an expired cert does not fail liveness.
		for _, want := range []string{"valkey-cli -p 6380 --tls --insecure", "--cert " + tlsMountPath + "/tls.crt", c.cmd} {
			if !strings.Contains(command, want) {
				t.Errorf("%s probe command %q missing %q", name, command, want)
			}
		}
	}
	for _, env := range container.Env {
		if env.Name == "REDISCLI_AUTH" {
			t.Errorf("probe needs no password, got %s in the container env", env.Name)
		}
	}
}

func TestApplyDefaults(t *testing.T) {
	tests := []struct {
		name          string
		in            *cachev1beta1.ValkeyCluster
		wantTopology  cachev1beta1.Topology
		wantProfile   cachev1beta1.Profile
		wantReplicas  int32
		wantStorageOK bool
	}{
		{
			name:          "empty fills replication+cache",
			in:            &cachev1beta1.ValkeyCluster{},
			wantTopology:  cachev1beta1.TopologyReplication,
			wantProfile:   cachev1beta1.ProfileCache,
			wantReplicas:  3,
			wantStorageOK: false, // Cache profile doesn't auto-fill Storage
		},
		{
			name: "standalone defaults to 1 replica",
			in: &cachev1beta1.ValkeyCluster{
				Spec: cachev1beta1.ValkeyClusterSpec{Topology: cachev1beta1.TopologyStandalone},
			},
			wantTopology: cachev1beta1.TopologyStandalone,
			wantProfile:  cachev1beta1.ProfileCache,
			wantReplicas: 1,
		},
		{
			name: "durable fills Storage with both mode",
			in: &cachev1beta1.ValkeyCluster{
				Spec: cachev1beta1.ValkeyClusterSpec{Profile: cachev1beta1.ProfileDurable},
			},
			wantTopology:  cachev1beta1.TopologyReplication,
			wantProfile:   cachev1beta1.ProfileDurable,
			wantReplicas:  3,
			wantStorageOK: true,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			tc.in.Default()
			if tc.in.Spec.Topology != tc.wantTopology {
				t.Errorf("Topology = %q, want %q", tc.in.Spec.Topology, tc.wantTopology)
			}
			if tc.in.Spec.Profile != tc.wantProfile {
				t.Errorf("Profile = %q, want %q", tc.in.Spec.Profile, tc.wantProfile)
			}
			if tc.in.Spec.Replicas != tc.wantReplicas {
				t.Errorf("Replicas = %d, want %d", tc.in.Spec.Replicas, tc.wantReplicas)
			}
			if (tc.in.Spec.Storage != nil) != tc.wantStorageOK {
				t.Errorf("Storage set = %v, want %v", tc.in.Spec.Storage != nil, tc.wantStorageOK)
			}
		})
	}
}

func TestTotalReplicas(t *testing.T) {
	tests := []struct {
		name string
		in   *cachev1beta1.ValkeyCluster
		want int32
	}{
		{
			name: "replication uses spec.replicas",
			in: &cachev1beta1.ValkeyCluster{Spec: cachev1beta1.ValkeyClusterSpec{
				Topology: cachev1beta1.TopologyReplication, Replicas: 5,
			}},
			want: 5,
		},
		{
			name: "cluster multiplies shards by 1+replicasPerShard",
			in: &cachev1beta1.ValkeyCluster{Spec: cachev1beta1.ValkeyClusterSpec{
				Topology:         cachev1beta1.TopologyCluster,
				Shards:           ptr.To[int32](3),
				ReplicasPerShard: ptr.To[int32](2),
			}},
			want: 9,
		},
		{
			name: "cluster with zero replicas per shard equals shards",
			in: &cachev1beta1.ValkeyCluster{Spec: cachev1beta1.ValkeyClusterSpec{
				Topology: cachev1beta1.TopologyCluster,
				Shards:   ptr.To[int32](6),
			}},
			want: 6,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := totalReplicas(tc.in); got != tc.want {
				t.Errorf("totalReplicas = %d, want %d", got, tc.want)
			}
		})
	}
}

func TestStatefulSetReplicasHoldsDuringScaleDown(t *testing.T) {
	// Cluster scaling down: spec wants 3 shards, cluster currently has 6 pods.
	// The StatefulSet must stay at 6 until runClusterScaleDown reshards.
	vc := &cachev1beta1.ValkeyCluster{
		Spec: cachev1beta1.ValkeyClusterSpec{
			Topology: cachev1beta1.TopologyCluster,
			Shards:   ptr.To[int32](3),
		},
		Status: cachev1beta1.ValkeyClusterStatus{LastAppliedReplicas: 6},
	}
	if got := statefulSetReplicas(vc); got != 6 {
		t.Errorf("statefulSetReplicas during scale-down = %d, want 6 (hold)", got)
	}

	// After the scale-down Job advances LastAppliedReplicas down to 3,
	// statefulSetReplicas should return the new spec value.
	vc.Status.LastAppliedReplicas = 3
	if got := statefulSetReplicas(vc); got != 3 {
		t.Errorf("statefulSetReplicas after scale-down = %d, want 3", got)
	}

	// Replication topology: never holds.
	repl := &cachev1beta1.ValkeyCluster{
		Spec:   cachev1beta1.ValkeyClusterSpec{Topology: cachev1beta1.TopologyReplication, Replicas: 3},
		Status: cachev1beta1.ValkeyClusterStatus{LastAppliedReplicas: 9},
	}
	if got := statefulSetReplicas(repl); got != 3 {
		t.Errorf("statefulSetReplicas Replication = %d, want 3", got)
	}
}

func TestComputeMaxmemory(t *testing.T) {
	tests := []struct {
		name  string
		limit string
		want  string
	}{
		{"no limit", "", ""},
		{"1Gi → 60%", "1Gi", "644245094b"},    // 1073741824 * 60 / 100
		{"2Gi → 60%", "2Gi", "1288490188b"},   // 2147483648 * 60 / 100
		{"100Mi → 60%", "100Mi", "62914560b"}, // 104857600 * 60 / 100
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			vc := minimalCR()
			if tc.limit != "" {
				vc.Spec.Resources.Limits = corev1.ResourceList{
					corev1.ResourceMemory: resource.MustParse(tc.limit),
				}
			}
			if got := computeMaxmemory(vc); got != tc.want {
				t.Errorf("computeMaxmemory(%q) = %q, want %q", tc.limit, got, tc.want)
			}
		})
	}
}

func TestPersistenceMode(t *testing.T) {
	tests := []struct {
		name    string
		profile cachev1beta1.Profile
		storage *cachev1beta1.StorageSpec
		want    string
	}{
		{"cache, no storage → none", cachev1beta1.ProfileCache, nil, "none"},
		{"durable, no storage → both", cachev1beta1.ProfileDurable, nil, "both"},
		{"explicit aof wins over profile", cachev1beta1.ProfileCache, &cachev1beta1.StorageSpec{Mode: "aof"}, "aof"},
		{"explicit none wins over profile", cachev1beta1.ProfileDurable, &cachev1beta1.StorageSpec{Mode: "none"}, "none"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			vc := minimalCR()
			vc.Spec.Profile = tc.profile
			vc.Spec.Storage = tc.storage
			if got := persistenceMode(vc); got != tc.want {
				t.Errorf("persistenceMode = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestConfigHashFromDataIsDeterministicAndSensitive(t *testing.T) {
	a := map[string]string{"valkey.conf": "port 6379\nmaxmemory 1g\n"}
	b := map[string]string{"valkey.conf": "port 6379\nmaxmemory 1g\n"}
	if configHashFromData(a) != configHashFromData(b) {
		t.Errorf("identical data produced different hashes")
	}
	// Different content → different hash.
	b["valkey.conf"] = "port 6379\nmaxmemory 2g\n"
	if configHashFromData(a) == configHashFromData(b) {
		t.Errorf("changed content produced the same hash")
	}
	// Key reordering does not matter — hash is over sorted keys.
	c := map[string]string{"b": "x", "a": "y"}
	d := map[string]string{"a": "y", "b": "x"}
	if configHashFromData(c) != configHashFromData(d) {
		t.Errorf("key-order changed the hash; should sort")
	}
}

func TestValkeyConfigArgQuotesSpecialCharacters(t *testing.T) {
	tests := []struct {
		name  string
		value string
		want  string
	}{
		{name: "plain", value: "secret", want: `"secret"`},
		{name: "double quote", value: `abc"def`, want: `"abc\"def"`},
		{name: "space backslash hash", value: `a b\c#d`, want: `"a b\\c#d"`},
		{name: "leading hash", value: `#comment`, want: `"#comment"`},
		{name: "newline", value: "line\nnext", want: `"line\nnext"`},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := valkeyConfigArg(tc.value); got != tc.want {
				t.Errorf("valkeyConfigArg(%q) = %q, want %q", tc.value, got, tc.want)
			}
		})
	}
}

func TestRenderValkeyConfHasProfileDefaults(t *testing.T) {
	tests := []struct {
		name           string
		profile        cachev1beta1.Profile
		wantPolicy     string
		wantPersistOff bool
		wantAOF        bool
	}{
		{"cache → allkeys-lru, no AOF", cachev1beta1.ProfileCache, "allkeys-lru", true, false},
		{"durable → noeviction, AOF on", cachev1beta1.ProfileDurable, "noeviction", false, true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			vc := minimalCR()
			vc.Spec.Profile = tc.profile
			conf := renderValkeyConf(vc)
			if !strings.Contains(conf, "maxmemory-policy "+tc.wantPolicy) {
				t.Errorf("missing maxmemory-policy %s\n%s", tc.wantPolicy, conf)
			}
			if tc.wantAOF && !strings.Contains(conf, "appendonly yes") {
				t.Errorf("missing appendonly yes for durable")
			}
			if tc.wantPersistOff && !strings.Contains(conf, "appendonly no") {
				t.Errorf("missing appendonly no for cache")
			}
			// aclfile must always be present.
			if !strings.Contains(conf, "aclfile "+dataMountPath+"/users.acl") {
				t.Errorf("missing aclfile directive")
			}
		})
	}
}

func TestRenderValkeyConfSaveSchedule(t *testing.T) {
	// valkey.conf adds up the save lines after the first one, so the mode's
	// schedule must not be written next to spec.config.save. A blank
	// spec.config.save (empty or only spaces) keeps the mode's schedule: its
	// bare save line changes nothing, and '""' turns snapshots off.
	const custom = "900 1 300 10"
	for _, tc := range []struct{ mode, appendonly, schedule string }{
		{"rdb", "no", defaultSaveSchedule},
		{"both", "yes", defaultSaveSchedule},
		{"aof", "yes", `""`},
		{"none", "no", `""`},
	} {
		for _, cs := range []struct {
			name, save string
			set        bool
			want       []string
		}{
			{"unset", "", false, []string{"save " + tc.schedule}},
			{"blank", "", true, []string{"save " + tc.schedule, "save "}},
			{"spaces", "  ", true, []string{"save " + tc.schedule, "save   "}},
			{"custom", custom, true, []string{"save " + custom}},
			{"disabled", `""`, true, []string{`save ""`}},
		} {
			t.Run(tc.mode+"/"+cs.name, func(t *testing.T) {
				vc := minimalCR()
				vc.Spec.Storage = &cachev1beta1.StorageSpec{Mode: tc.mode}
				if cs.set {
					vc.Spec.Config = map[string]string{"save": cs.save}
				}
				conf := renderValkeyConf(vc)
				var saves []string
				for line := range strings.SplitSeq(conf, "\n") {
					if strings.HasPrefix(line, "save ") {
						saves = append(saves, line)
					}
				}
				if !slices.Equal(saves, cs.want) {
					t.Errorf("save lines = %q, want %q\n%s", saves, cs.want, conf)
				}
				if !strings.Contains(conf, "\nappendonly "+tc.appendonly+"\n") {
					t.Errorf("missing appendonly %s\n%s", tc.appendonly, conf)
				}
			})
		}
	}
}

func TestRenderInitScriptSeedsDefaultUserACL(t *testing.T) {
	// With auth on, the init script must seed users.acl with a passworded
	// default user — otherwise an empty aclfile resets default to nopass and
	// silently overrides requirepass.
	vc := minimalCR()
	vc.Spec.Auth = &cachev1beta1.AuthSpec{Enabled: new(true)}
	script := renderInitScript(vc)

	for _, want := range []string{
		"users.acl",
		`printf '%s' "$VALKEY_PASSWORD"`,           // hash is computed from the exact Secret value
		"user default on #$PW_HASH ~* &* +@all",    // seeded default user carries the password hash
		"[ ! -s " + dataMountPath + "/users.acl ]", // only seed when empty (don't clobber ACL SAVE)
	} {
		if !strings.Contains(script, want) {
			t.Errorf("init script missing %q\n%s", want, script)
		}
	}
	if strings.Contains(script, "sed -n 's/^requirepass //p'") {
		t.Errorf("init script must not parse the escaped config password back out of runtime.conf\n%s", script)
	}
	// It must NOT blindly create an empty file in the auth case.
	if strings.Contains(script, "touch "+dataMountPath+"/users.acl") {
		t.Errorf("init script still touches an empty users.acl (the bug)\n%s", script)
	}
	// Replication topology does NOT seed the sentinel ACL user.
	if strings.Contains(script, "user sentinel-user") {
		t.Errorf("non-Sentinel topology must not seed the sentinel ACL user\n%s", script)
	}
}

func TestRenderInitScriptSeedsSentinelACLUser(t *testing.T) {
	// Sentinel topology with auth seeds a dedicated sentinel-user with the
	// minimal per-command set + all channels, NO key glob → no data access, used
	// to reach the master via `sentinel auth-user`.
	vc := minimalCR()
	vc.Spec.Topology = cachev1beta1.TopologySentinel
	vc.Spec.Sentinel = &cachev1beta1.SentinelSpec{Replicas: 3}
	vc.Spec.Auth = &cachev1beta1.AuthSpec{Enabled: new(true)}
	script := renderInitScript(vc)

	if !strings.Contains(script, "user sentinel-user on #$PW_HASH &* "+sentinelACLCommands) {
		t.Errorf("Sentinel init script must seed the sentinel ACL user with the minimal command set\n%s", script)
	}
	// The narrowed user must NOT carry +@all (all commands) any more.
	if strings.Contains(script, "user sentinel-user on #$PW_HASH &* +@all") {
		t.Errorf("sentinel-user must use the minimal command set, not +@all\n%s", script)
	}
	// No key glob (~) for the sentinel user — it must not read/write data.
	if strings.Contains(script, "user sentinel-user on #$PW_HASH ~*") {
		t.Errorf("sentinel-user must not have key access (~*)\n%s", script)
	}
	// Spot-check a couple of essential commands are present.
	for _, cmd := range []string{"+slaveof", "+info", "+subscribe", "+config|rewrite", "+client|kill"} {
		if !strings.Contains(script, cmd) {
			t.Errorf("sentinel-user ACL missing required command %q\n%s", cmd, script)
		}
	}
}

func TestRenderInitScriptNoPasswordLeavesACLEmpty(t *testing.T) {
	// Auth disabled: no requirepass, so the seed branch falls through to an
	// empty file and the default user stays nopass (intended).
	vc := minimalCR()
	vc.Spec.Auth = nil
	script := renderInitScript(vc)
	if !strings.Contains(script, ": > "+dataMountPath+"/users.acl") {
		t.Errorf("init script should fall back to an empty users.acl when no password\n%s", script)
	}
}

// runInitScript executes the rendered config-init script against temp dirs
// standing in for the config and data mounts, as the init container would, and
// returns the resulting users.acl. An empty password runs it as with auth off
// (no VALKEY_PASSWORD in the environment).
func runInitScript(t *testing.T, vc *cachev1beta1.ValkeyCluster, dataDir, password string) string {
	t.Helper()
	cfgDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(cfgDir, "valkey.conf"), []byte("port 6379\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	script := strings.NewReplacer(configMountPath, cfgDir, dataMountPath, dataDir).Replace(renderInitScript(vc))
	cmd := exec.Command("sh", "-c", script)
	cmd.Env = []string{"PATH=" + os.Getenv("PATH"), "HOSTNAME=" + vc.Name + "-1", "POD_NAMESPACE=" + vc.Namespace, "WELLCAKE_INTERNAL_PASSWORD=probe-password"}
	if password != "" {
		cmd.Env = append(cmd.Env, "VALKEY_PASSWORD="+password)
	}
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("init script failed: %v\n%s", err, out)
	}
	acl, err := os.ReadFile(filepath.Join(dataDir, "users.acl"))
	if err != nil {
		t.Fatal(err)
	}
	return string(acl)
}

// Turning auth off must drop the password the operator seeded into users.acl on
// the data volume: the init script only seeded and re-keyed it, so a cluster
// switched to auth.enabled=false kept requiring the old password (the
// aclfile wins over the now-absent requirepass) and the exporter, which no
// longer gets the password, could not log in. Users persisted by ACL SAVE
// (ValkeyACL) must survive both ways.
func TestInitScriptAuthToggleRewritesManagedACLUsers(t *testing.T) {
	const pw = "s3cret"
	hash := fmt.Sprintf("%x", sha256.Sum256([]byte(pw)))
	const appUser = "user app on #0123 ~app:* +get"

	cluster := minimalCR()
	cluster.Spec.Topology = cachev1beta1.TopologyCluster
	cluster.Spec.Shards = ptr.To[int32](3)
	standalone := minimalCR()
	standalone.Spec.Topology = cachev1beta1.TopologyStandalone
	for name, vc := range map[string]*cachev1beta1.ValkeyCluster{
		"standalone":  standalone,
		"replication": minimalCR(),
		"sentinel":    sentinelCR(),
		"cluster":     cluster,
	} {
		t.Run(name, func(t *testing.T) {
			managed := []string{"default"}
			if topologyReplicates(vc) {
				managed = append(managed, replicationACLUser)
			}
			if vc.Spec.Topology == cachev1beta1.TopologySentinel {
				managed = append(managed, sentinelACLUser)
			}
			dataDir := t.TempDir()

			// Auth on: every operator-managed user carries the password hash.
			acl := runInitScript(t, vc, dataDir, pw)
			for _, u := range managed {
				if !strings.Contains(acl, "user "+u+" on #"+hash+" ") {
					t.Fatalf("auth on: %s not seeded with the password\n%s", u, acl)
				}
			}
			// A user persisted by ACL SAVE (ValkeyACL).
			if err := os.WriteFile(filepath.Join(dataDir, "users.acl"), []byte(acl+appUser+"\n"), 0o600); err != nil {
				t.Fatal(err)
			}

			// Auth off: no operator-managed user left, so default is nopass again.
			acl = runInitScript(t, vc, dataDir, "")
			for _, u := range managed {
				if strings.Contains(acl, "user "+u+" ") {
					t.Errorf("auth off: %s still in users.acl\n%s", u, acl)
				}
			}
			if strings.Contains(acl, hash) {
				t.Errorf("auth off: password hash still in users.acl\n%s", acl)
			}
			if !strings.Contains(acl, appUser) {
				t.Errorf("auth off: ValkeyACL user lost\n%s", acl)
			}

			// Auth on again: managed users re-seeded, ValkeyACL user kept.
			acl = runInitScript(t, vc, dataDir, pw)
			for _, u := range managed {
				if !strings.Contains(acl, "user "+u+" on #"+hash+" ") {
					t.Errorf("auth back on: %s not re-seeded\n%s", u, acl)
				}
			}
			if !strings.Contains(acl, appUser) {
				t.Errorf("auth back on: ValkeyACL user lost\n%s", acl)
			}
		})
	}
}

func TestRenderValkeyConfMutualTLS(t *testing.T) {
	vc := minimalCR()
	vc.Spec.TLS = &cachev1beta1.TLSSpec{Enabled: true}
	if got := renderValkeyConf(vc); !strings.Contains(got, "tls-auth-clients optional") {
		t.Errorf("TLS without MutualTLS should keep client auth optional\n%s", got)
	}
	vc.Spec.TLS.MutualTLS = true
	if got := renderValkeyConf(vc); !strings.Contains(got, "tls-auth-clients yes") {
		t.Errorf("MutualTLS=true must enforce client auth (tls-auth-clients yes)\n%s", got)
	}
}

func TestInitScriptEscapesPasswordArguments(t *testing.T) {
	vc := minimalCR()
	const password = "a\"\\\n"
	dataDir := t.TempDir()
	runInitScript(t, vc, dataDir, password)
	conf, err := os.ReadFile(filepath.Join(dataDir, "runtime.conf"))
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{`requirepass "\x61\x22\x5c\x0a"`, `masterauth "\x61\x22\x5c\x0a"`} {
		if !strings.Contains(string(conf), want) {
			t.Errorf("runtime.conf is missing %q\n%s", want, conf)
		}
	}
}

func TestInternalEndpoint(t *testing.T) {
	vc := minimalCR()
	vc.Name = "web"
	vc.Namespace = "apps"
	if got := internalEndpoint(vc); got != "web.apps.svc:6379" {
		t.Errorf("internalEndpoint = %q, want web.apps.svc:6379", got)
	}
	vc.Spec.TLS = &cachev1beta1.TLSSpec{Enabled: true}
	if got := internalEndpoint(vc); got != "web.apps.svc:6380" {
		t.Errorf("TLS internalEndpoint = %q, want web.apps.svc:6380", got)
	}
}

func TestRenderValkeyConfClusterDirectives(t *testing.T) {
	vc := minimalCR()
	vc.Spec.Topology = cachev1beta1.TopologyCluster
	vc.Spec.Shards = ptr.To[int32](3)
	vc.Spec.Profile = cachev1beta1.ProfileDurable

	conf := renderValkeyConf(vc)
	for _, want := range []string{
		"cluster-enabled yes",
		"cluster-config-file " + dataMountPath + "/nodes.conf",
		"cluster-node-timeout 5000",
		"cluster-require-full-coverage yes", // Durable requires it
	} {
		if !strings.Contains(conf, want) {
			t.Errorf("missing %q\n%s", want, conf)
		}
	}
}

func TestRenderValkeyConfReplBacklog(t *testing.T) {
	withLimit := func(topo cachev1beta1.Topology, lim string) *cachev1beta1.ValkeyCluster {
		vc := minimalCR()
		vc.Spec.Topology = topo
		vc.Spec.Resources.Limits = corev1.ResourceList{corev1.ResourceMemory: resource.MustParse(lim)}
		return vc
	}

	// Replication with a small limit clamps to the 16MB floor.
	if conf := renderValkeyConf(withLimit(cachev1beta1.TopologyReplication, "64Mi")); !strings.Contains(conf, "repl-backlog-size 16777216b") {
		t.Errorf("64Mi limit should clamp backlog to 16MB floor\n%s", conf)
	}
	// A large limit clamps to the 256MB ceiling.
	if conf := renderValkeyConf(withLimit(cachev1beta1.TopologyReplication, "32Gi")); !strings.Contains(conf, "repl-backlog-size 268435456b") {
		t.Errorf("32Gi limit should clamp backlog to 256MB ceiling\n%s", conf)
	}
	// Mid-range scales to ~1/16 of the limit (2Gi → 128MB).
	if conf := renderValkeyConf(withLimit(cachev1beta1.TopologyReplication, "2Gi")); !strings.Contains(conf, "repl-backlog-size 134217728b") {
		t.Errorf("2Gi limit should size backlog to 128MB\n%s", conf)
	}
	// Standalone never has replicas → no backlog line.
	if conf := renderValkeyConf(withLimit(cachev1beta1.TopologyStandalone, "2Gi")); strings.Contains(conf, "repl-backlog-size") {
		t.Errorf("Standalone must not set repl-backlog-size\n%s", conf)
	}
	// Explicit user config wins over the computed default.
	vc := withLimit(cachev1beta1.TopologyReplication, "2Gi")
	vc.Spec.Config = map[string]string{"repl-backlog-size": "512mb"}
	conf := renderValkeyConf(vc)
	if !strings.Contains(conf, "repl-backlog-size 512mb") || strings.Contains(conf, "repl-backlog-size 134217728b") {
		t.Errorf("user repl-backlog-size override must win\n%s", conf)
	}
}

func TestBuildExporterTLS(t *testing.T) {
	envOf := func(c corev1.Container) map[string]string {
		m := map[string]string{}
		for _, e := range c.Env {
			m[e.Name] = e.Value
		}
		return m
	}

	// Plaintext: redis:// on 6379, no skip-verify.
	plainCR := minimalCR()
	plainCR.Spec.Metrics = &cachev1beta1.MetricsSpec{Enabled: true}
	plain := envOf(buildExporter(plainCR))
	if plain["REDIS_ADDR"] != "redis://localhost:6379" {
		t.Errorf("plaintext REDIS_ADDR = %q", plain["REDIS_ADDR"])
	}
	if _, ok := plain["REDIS_EXPORTER_SKIP_TLS_VERIFICATION"]; ok {
		t.Errorf("skip-verify must not be set without TLS")
	}

	// TLS: rediss:// on 6380, skip-verify on (self-signed CA, localhost).
	vc := minimalCR()
	vc.Spec.Metrics = &cachev1beta1.MetricsSpec{Enabled: true}
	vc.Spec.TLS = &cachev1beta1.TLSSpec{Enabled: true}
	tls := envOf(buildExporter(vc))
	if tls["REDIS_ADDR"] != "rediss://localhost:6380" {
		t.Errorf("TLS REDIS_ADDR = %q, want rediss://localhost:6380", tls["REDIS_ADDR"])
	}
	if tls["REDIS_EXPORTER_SKIP_TLS_VERIFICATION"] != "true" {
		t.Errorf("TLS exporter must set REDIS_EXPORTER_SKIP_TLS_VERIFICATION=true; got %q", tls["REDIS_EXPORTER_SKIP_TLS_VERIFICATION"])
	}
}

func TestBuildExporterAuthSecret(t *testing.T) {
	passwordSecretRef := func(c corev1.Container) string {
		for _, e := range c.Env {
			if e.Name == "REDIS_PASSWORD" && e.ValueFrom != nil && e.ValueFrom.SecretKeyRef != nil {
				return e.ValueFrom.SecretKeyRef.Name
			}
		}
		return ""
	}

	// Both auth modes use independent credentials for the exporter.
	gen := minimalCR()
	gen.Spec.Metrics = &cachev1beta1.MetricsSpec{Enabled: true}
	gen.Spec.Auth = &cachev1beta1.AuthSpec{Enabled: new(true)}
	if got := passwordSecretRef(buildExporter(gen)); got != internalAuthSecretName(gen) {
		t.Errorf("exporter password secret = %q, want %q", got, internalAuthSecretName(gen))
	}

	ext := minimalCR()
	ext.Spec.Metrics = &cachev1beta1.MetricsSpec{Enabled: true}
	ext.Spec.Auth = &cachev1beta1.AuthSpec{Enabled: new(true), ExistingSecret: "my-auth"}
	if got := passwordSecretRef(buildExporter(ext)); got != internalAuthSecretName(ext) {
		t.Errorf("exporter password secret = %q, want %q", got, internalAuthSecretName(ext))
	}
}

func TestBuildStatefulSetConfigInitGetsAuthPasswordEnv(t *testing.T) {
	passwordSecretRef := func(vc *cachev1beta1.ValkeyCluster) string {
		sts := buildStatefulSet(vc, "h", false)
		for _, e := range sts.Spec.Template.Spec.InitContainers[0].Env {
			if e.Name == envValkeyPassword && e.ValueFrom != nil && e.ValueFrom.SecretKeyRef != nil {
				return e.ValueFrom.SecretKeyRef.Name
			}
		}
		return ""
	}

	gen := minimalCR()
	gen.Spec.Auth = &cachev1beta1.AuthSpec{Enabled: new(true)}
	if got := passwordSecretRef(gen); got != "test-auth" {
		t.Errorf("config-init password secret = %q, want generated test-auth", got)
	}

	ext := minimalCR()
	ext.Spec.Auth = &cachev1beta1.AuthSpec{Enabled: new(true), ExistingSecret: "my-auth"}
	if got := passwordSecretRef(ext); got != "my-auth" {
		t.Errorf("config-init password secret = %q, want existingSecret my-auth", got)
	}

	disabled := minimalCR()
	if got := passwordSecretRef(disabled); got != "" {
		t.Errorf("config-init should not get VALKEY_PASSWORD when auth is disabled, got secret %q", got)
	}
}

func TestBuildHeadlessServiceHasGossipPortOnlyForCluster(t *testing.T) {
	vc := minimalCR()
	svc := buildHeadlessService(vc)
	if hasPort(svc.Spec.Ports, "gossip") {
		t.Errorf("Replication headless should not expose gossip")
	}

	vc.Spec.Topology = cachev1beta1.TopologyCluster
	svc = buildHeadlessService(vc)
	if !hasPort(svc.Spec.Ports, "gossip") {
		t.Errorf("Cluster headless must expose gossip port")
	}
}

func hasPort(ports []corev1.ServicePort, name string) bool {
	for _, p := range ports {
		if p.Name == name {
			return true
		}
	}
	return false
}

func TestBuildStatefulSetParallelPodManagement(t *testing.T) {
	// Parallel avoids OrderedReady blocking the whole set on a single Pending pod.
	for _, topo := range []cachev1beta1.Topology{
		cachev1beta1.TopologyReplication, cachev1beta1.TopologyCluster, cachev1beta1.TopologySentinel,
	} {
		vc := minimalCR()
		vc.Spec.Topology = topo
		if topo == cachev1beta1.TopologyCluster {
			vc.Spec.Shards = ptr.To[int32](3)
		}
		sts := buildStatefulSet(vc, "h", false)
		if sts.Spec.PodManagementPolicy != appsv1.ParallelPodManagement {
			t.Errorf("topology %s: PodManagementPolicy = %q, want Parallel", topo, sts.Spec.PodManagementPolicy)
		}
	}
}

func TestBuildStatefulSetMemoryStorage(t *testing.T) {
	// storage.medium=Memory → no PVC template; data dir is a tmpfs emptyDir.
	vc := minimalCR()
	vc.Spec.Profile = cachev1beta1.ProfileCache
	vc.Spec.Storage = &cachev1beta1.StorageSpec{Medium: "Memory"}
	sts := buildStatefulSet(vc, "h", false)

	if len(sts.Spec.VolumeClaimTemplates) != 0 {
		t.Errorf("Memory medium must have NO volumeClaimTemplates, got %d", len(sts.Spec.VolumeClaimTemplates))
	}
	var dataVol *corev1.Volume
	for i := range sts.Spec.Template.Spec.Volumes {
		if sts.Spec.Template.Spec.Volumes[i].Name == dataVolumeName {
			dataVol = &sts.Spec.Template.Spec.Volumes[i]
		}
	}
	if dataVol == nil {
		t.Fatalf("expected a %q emptyDir volume in the pod template", dataVolumeName)
	}
	if dataVol.EmptyDir == nil || dataVol.EmptyDir.Medium != corev1.StorageMediumMemory {
		t.Errorf("data volume must be a tmpfs (medium=Memory) emptyDir, got %+v", dataVol.VolumeSource)
	}
	if dataVol.EmptyDir.SizeLimit == nil {
		t.Errorf("tmpfs data volume should have a sizeLimit guard rail")
	}

	// Default (Disk) keeps the PVC template.
	vcDisk := minimalCR()
	if sts := buildStatefulSet(vcDisk, "h", false); len(sts.Spec.VolumeClaimTemplates) != 1 {
		t.Errorf("default (Disk) medium must keep 1 volumeClaimTemplate, got %d", len(sts.Spec.VolumeClaimTemplates))
	}
}

func TestBuildStatefulSetInitContainerCount(t *testing.T) {
	tests := []struct {
		name      string
		mutate    func(*cachev1beta1.ValkeyCluster)
		wantCount int
	}{
		{
			name:      "default → 1 init (config-init)",
			mutate:    func(*cachev1beta1.ValkeyCluster) {},
			wantCount: 1,
		},
		{
			name: "with restoreFrom → 2 init (restore + config-init)",
			mutate: func(vc *cachev1beta1.ValkeyCluster) {
				vc.Spec.RestoreFrom = &cachev1beta1.RestoreSpec{
					SourceKey: "backups/foo.rdb",
					S3: &cachev1beta1.S3Spec{
						Bucket:            "b",
						CredentialsSecret: "c",
					},
				}
			},
			wantCount: 2,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			vc := minimalCR()
			tc.mutate(vc)
			sts := buildStatefulSet(vc, "deadbeef", false)
			got := len(sts.Spec.Template.Spec.InitContainers)
			if got != tc.wantCount {
				t.Errorf("init containers = %d, want %d", got, tc.wantCount)
			}
			// configHash annotation is propagated.
			if sts.Spec.Template.Annotations[configHashAnnotation] != "deadbeef" {
				t.Errorf("missing config-hash annotation")
			}
		})
	}
}

// s4CR builds a Replication cluster that pulls from an external TLS primary
// signed by its own CA (S4 source-CA merge).
func s4CR() *cachev1beta1.ValkeyCluster {
	vc := minimalCR()
	vc.Spec.Topology = cachev1beta1.TopologyReplication
	vc.Spec.TLS = &cachev1beta1.TLSSpec{Enabled: true}
	vc.Spec.ReplicateFrom = &cachev1beta1.ReplicateFromSpec{
		Host:     "src-primary.dc2.svc.cluster.local",
		Port:     6380,
		TLS:      true,
		CASecret: &cachev1beta1.SourceCASecretRef{Name: "source-ca"},
	}
	return vc
}

func findVolume(vols []corev1.Volume, name string) *corev1.Volume {
	for i := range vols {
		if vols[i].Name == name {
			return &vols[i]
		}
	}
	return nil
}

func hasMount(mounts []corev1.VolumeMount, name string) bool {
	for i := range mounts {
		if mounts[i].Name == name {
			return true
		}
	}
	return false
}

func TestSourceCAMergeRendersCombinedBundle(t *testing.T) {
	vc := s4CR()

	// tls-ca-cert-file must point at the combined bundle on the data PVC, not the
	// cluster's own ca.crt — otherwise the outbound link to the source can't be
	// verified against the source CA.
	conf := renderValkeyConf(vc)
	if !strings.Contains(conf, "tls-ca-cert-file "+dataMountPath+"/ca-bundle.crt") {
		t.Errorf("tls-ca-cert-file must target the combined bundle\n%s", conf)
	}

	// The init script builds the bundle (local CA + source CA) and still wires up
	// replication + tls-replication.
	script := renderInitScript(vc)
	for _, want := range []string{
		"cat " + tlsMountPath + "/ca.crt " + sourceCAMountPath + "/ca.crt > " + dataMountPath + "/ca-bundle.crt",
		"replicaof src-primary.dc2.svc.cluster.local 6380",
		"tls-replication yes",
		"SOURCE_PASSWORD_ARG=$(printf '%s' \"$SOURCE_PASSWORD\" | valkey_config_arg)",
		"masterauth ${SOURCE_PASSWORD_ARG}",
	} {
		if !strings.Contains(script, want) {
			t.Errorf("init script missing %q\n%s", want, script)
		}
	}

	// Pod template carries the source-ca volume, and config-init mounts both the
	// local TLS Secret and the source CA so the merge can read both.
	sts := buildStatefulSet(vc, "h", false)
	vol := findVolume(sts.Spec.Template.Spec.Volumes, sourceCAVolumeName)
	if vol == nil || vol.Secret == nil {
		t.Fatalf("expected a %q secret volume", sourceCAVolumeName)
	}
	if vol.Secret.SecretName != "source-ca" {
		t.Errorf("source-ca volume secret = %q, want source-ca", vol.Secret.SecretName)
	}
	if len(vol.Secret.Items) != 1 || vol.Secret.Items[0].Key != "ca.crt" || vol.Secret.Items[0].Path != "ca.crt" {
		t.Errorf("source-ca volume must project key→ca.crt, got %+v", vol.Secret.Items)
	}
	var configInit *corev1.Container
	for i := range sts.Spec.Template.Spec.InitContainers {
		if sts.Spec.Template.Spec.InitContainers[i].Name == "config-init" {
			configInit = &sts.Spec.Template.Spec.InitContainers[i]
		}
	}
	if configInit == nil {
		t.Fatal("config-init container not found")
	}
	if !hasMount(configInit.VolumeMounts, tlsVolumeName) || !hasMount(configInit.VolumeMounts, sourceCAVolumeName) {
		t.Errorf("config-init must mount both %q and %q, got %+v", tlsVolumeName, sourceCAVolumeName, configInit.VolumeMounts)
	}
}

func TestSourceCAMergeCustomKeyProjection(t *testing.T) {
	vc := s4CR()
	vc.Spec.ReplicateFrom.CASecret.Key = "issuing-ca.pem"
	sts := buildStatefulSet(vc, "h", false)
	vol := findVolume(sts.Spec.Template.Spec.Volumes, sourceCAVolumeName)
	if vol == nil || vol.Secret == nil || len(vol.Secret.Items) != 1 {
		t.Fatalf("expected source-ca volume with one item, got %+v", vol)
	}
	// Whatever the configured key, it's projected to the fixed ca.crt path so the
	// merge command stays static.
	if vol.Secret.Items[0].Key != "issuing-ca.pem" || vol.Secret.Items[0].Path != "ca.crt" {
		t.Errorf("custom key must project issuing-ca.pem→ca.crt, got %+v", vol.Secret.Items[0])
	}
}

func TestSourceCAMergeOffWithoutCASecret(t *testing.T) {
	// replicateFrom + TLS but no caSecret (source shares the CA): no bundle, no
	// extra volume, tls-ca-cert-file stays the cluster's own ca.crt.
	vc := s4CR()
	vc.Spec.ReplicateFrom.CASecret = nil

	if sourceCAMergeEnabled(vc) {
		t.Fatal("merge must be disabled without caSecret")
	}
	if got := caCertPath(vc); got != tlsMountPath+"/ca.crt" {
		t.Errorf("caCertPath = %q, want cluster ca.crt", got)
	}
	if strings.Contains(renderInitScript(vc), "ca-bundle.crt") {
		t.Error("init script must not build a bundle without caSecret")
	}
	sts := buildStatefulSet(vc, "h", false)
	if findVolume(sts.Spec.Template.Spec.Volumes, sourceCAVolumeName) != nil {
		t.Error("no source-ca volume expected without caSecret")
	}
}

func TestSourceCAMergeRequiresLocalTLS(t *testing.T) {
	// caSecret without local TLS is rejected by CEL/webhook, but the helper must
	// be defensive: no local cert/key means no bundle (caCertPath stays default,
	// which is moot since TLS is off).
	vc := s4CR()
	vc.Spec.TLS = nil
	if sourceCAMergeEnabled(vc) {
		t.Error("merge must require local TLS")
	}
}

func TestParseClusterNodes(t *testing.T) {
	// One healthy 3-shard cluster, each primary with one replica.
	raw := `aaa11 demo-0.demo-headless.demo.svc.cluster.local:6379@16379,demo-0.demo-headless.demo.svc.cluster.local myself,master - 0 0 1 connected 0-5460
bbb22 demo-1.demo-headless.demo.svc.cluster.local:6379@16379,demo-1.demo-headless.demo.svc.cluster.local master - 0 0 2 connected 5461-10922
ccc33 demo-2.demo-headless.demo.svc.cluster.local:6379@16379,demo-2.demo-headless.demo.svc.cluster.local master - 0 0 3 connected 10923-16383
ddd44 demo-3.demo-headless.demo.svc.cluster.local:6379@16379,demo-3.demo-headless.demo.svc.cluster.local slave aaa11 0 0 1 connected
eee55 demo-4.demo-headless.demo.svc.cluster.local:6379@16379,demo-4.demo-headless.demo.svc.cluster.local slave bbb22 0 0 2 connected
fff66 demo-5.demo-headless.demo.svc.cluster.local:6379@16379,demo-5.demo-headless.demo.svc.cluster.local slave,fail ccc33 0 0 3 disconnected
`
	nodes := valkey.ParseClusterNodes(raw)
	if len(nodes) != 6 {
		t.Fatalf("expected 6 nodes, got %d", len(nodes))
	}
	if nodes[0].PodName != "demo-0" || !nodes[0].IsMaster() {
		t.Errorf("first node should be master demo-0; got %+v", nodes[0])
	}
	if !nodes[3].IsHealthy() {
		t.Errorf("ddd44 should be healthy")
	}
	if nodes[5].IsHealthy() {
		t.Errorf("fff66 should NOT be healthy (slave,fail + disconnected)")
	}
	if got := valkey.SlotsCount(nodes[0].Slots); got != 5461 {
		t.Errorf("demo-0 slot count = %d, want 5461", got)
	}
}

func TestSlotsCountHandlesRangesAndSingles(t *testing.T) {
	tests := []struct {
		name   string
		tokens []string
		want   int32
	}{
		{"single range", []string{"0-5460"}, 5461},
		{"single slot", []string{"42"}, 1},
		{"mixed", []string{"100", "200-202", "9000"}, 5},
		{"empty", nil, 0},
		{"garbage skipped", []string{"abc", "1-2", "[100->-id]"}, 2},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := valkey.SlotsCount(tc.tokens); got != tc.want {
				t.Errorf("SlotsCount(%v) = %d, want %d", tc.tokens, got, tc.want)
			}
		})
	}
}

func TestSummarizeShards(t *testing.T) {
	shards := []cachev1beta1.ShardStatus{
		{Index: 0, Health: cachev1beta1.ShardHealthReady},
		{Index: 1, Health: cachev1beta1.ShardHealthReady},
		{Index: 2, Health: cachev1beta1.ShardHealthDegraded},
		{Index: 3, Health: cachev1beta1.ShardHealthDown},
	}
	ready, bad := summarizeShards(shards)
	if ready != 2 {
		t.Errorf("ready = %d, want 2", ready)
	}
	if len(bad) != 2 || bad[0] != "2:Degraded" || bad[1] != "3:Down" {
		t.Errorf("bad = %v, want [2:Degraded 3:Down]", bad)
	}
}

func TestBuildStatefulSetPropagatesRestartToken(t *testing.T) {
	vc := minimalCR()
	vc.Annotations = map[string]string{restartAnnotation: "2026-05-28T10:00:00Z"}
	sts := buildStatefulSet(vc, "hash", false)
	if got := sts.Spec.Template.Annotations[restartedAtPodAnnotation]; got != "2026-05-28T10:00:00Z" {
		t.Errorf("restart token not propagated to pod template: %q", got)
	}

	// No restart annotation → no restart pod-template annotation (so steady
	// reconciles don't roll the StatefulSet).
	plain := buildStatefulSet(minimalCR(), "hash", false)
	if _, ok := plain.Spec.Template.Annotations[restartedAtPodAnnotation]; ok {
		t.Errorf("unexpected restart annotation on a cluster without a restart request")
	}
}

func TestBuildReshardJobRebalances(t *testing.T) {
	vc := &cachev1beta1.ValkeyCluster{
		ObjectMeta: metav1.ObjectMeta{Name: "c", Namespace: "ns"},
		Spec: cachev1beta1.ValkeyClusterSpec{
			Topology: cachev1beta1.TopologyCluster,
			Image:    "valkey/valkey:9.0",
			Shards:   ptr.To[int32](3),
		},
	}
	s := jobScript(buildReshardJob(vc, "", "c-reshard"))
	for _, want := range []string{"--cluster rebalance", "--cluster-use-empty-masters", "--cluster-yes"} {
		if !strings.Contains(s, want) {
			t.Errorf("reshard job script missing %q\n%s", want, s)
		}
	}
}

func TestPickFailoverTarget(t *testing.T) {
	vc := &cachev1beta1.ValkeyCluster{
		ObjectMeta: metav1.ObjectMeta{Name: "web"},
		Spec:       cachev1beta1.ValkeyClusterSpec{Topology: cachev1beta1.TopologyReplication, Replicas: 3},
	}
	survey := []podRole{
		{ordinal: 0, reachable: true, role: "master"},
		{ordinal: 1, reachable: true, role: "slave", offset: 100},
		{ordinal: 2, reachable: true, role: "slave", offset: 200},
	}

	// Auto: highest-offset replica wins.
	if tgt, ok := pickFailoverTarget(vc, survey, ""); !ok || tgt.ordinal != 2 {
		t.Errorf("auto target = %+v ok=%v, want ordinal 2", tgt, ok)
	}
	// Explicit valid replica.
	if tgt, ok := pickFailoverTarget(vc, survey, "web-1"); !ok || tgt.ordinal != 1 {
		t.Errorf("explicit target = %+v ok=%v, want ordinal 1", tgt, ok)
	}
	// Explicit target that is the current master → invalid.
	if _, ok := pickFailoverTarget(vc, survey, "web-0"); ok {
		t.Errorf("promoting the current master must be rejected")
	}
	// Non-existent pod → invalid.
	if _, ok := pickFailoverTarget(vc, survey, "web-9"); ok {
		t.Errorf("unknown target pod must be rejected")
	}
	// No reachable replicas → no target.
	down := []podRole{{ordinal: 0, reachable: true, role: "master"}, {ordinal: 1, reachable: false, role: "slave"}}
	if _, ok := pickFailoverTarget(vc, down, ""); ok {
		t.Errorf("no reachable replica should yield no target")
	}
}

// downElapsed gates the failover debounce: a replica is promoted only after the
// primary has been unreachable for >= the threshold (chaos C-5: no premature
// failover of a briefly-busy primary).
func TestDownElapsed(t *testing.T) {
	now := time.Now()
	// Below threshold → not yet promotable.
	if downElapsed(now.Add(-5*time.Second), now, 10*time.Second) {
		t.Errorf("primary down 5s (< 10s) must NOT be promoted yet")
	}
	// At / past threshold → promotable.
	if !downElapsed(now.Add(-10*time.Second), now, 10*time.Second) {
		t.Errorf("primary down 10s (>= 10s) must be promotable")
	}
	// The production default behaves the same.
	if downElapsed(now.Add(-(failoverDownAfter - time.Second)), now, failoverDownAfter) {
		t.Errorf("primary down just under %s must NOT be promoted yet", failoverDownAfter)
	}
	if !downElapsed(now.Add(-2*failoverDownAfter), now, failoverDownAfter) {
		t.Errorf("primary down past %s must be promotable", failoverDownAfter)
	}
}

// pickAuthoritativeMaster must choose by DATA first so a restarted, empty
// self-master never wins over the master that still holds the keyspace — the
// core of the cha-03 failover data-loss fix.
func TestPickAuthoritativeMaster(t *testing.T) {
	vc := &cachev1beta1.ValkeyCluster{
		ObjectMeta: metav1.ObjectMeta{Name: "web"},
		Spec:       cachev1beta1.ValkeyClusterSpec{Topology: cachev1beta1.TopologyReplication, Replicas: 3},
	}

	// Split brain: empty restarted self-master (pod-0, the old Status.Primary)
	// vs a promoted data-holding master (pod-1). Data wins despite pod-0 being
	// Status.Primary — otherwise the empty node would re-wipe the cluster.
	vc.Status.Primary = "web-0"
	masters := []podRole{
		{ordinal: 0, reachable: true, role: roleMaster, keys: 0},
		{ordinal: 1, reachable: true, role: roleMaster, keys: 500},
	}
	if m := pickAuthoritativeMaster(vc, masters); m.ordinal != 1 {
		t.Errorf("authoritative master = ordinal %d, want 1 (most data, not empty Status.Primary)", m.ordinal)
	}

	// Equal data → prefer the pod that is already Status.Primary (stability).
	vc.Status.Primary = "web-2"
	eq := []podRole{
		{ordinal: 0, reachable: true, role: roleMaster, keys: 500},
		{ordinal: 2, reachable: true, role: roleMaster, keys: 500},
	}
	if m := pickAuthoritativeMaster(vc, eq); m.ordinal != 2 {
		t.Errorf("equal-data authoritative master = ordinal %d, want 2 (Status.Primary)", m.ordinal)
	}

	// Equal data, none is Status.Primary → lowest ordinal.
	vc.Status.Primary = ""
	if m := pickAuthoritativeMaster(vc, eq); m.ordinal != 0 {
		t.Errorf("tiebreak authoritative master = ordinal %d, want 0 (lowest ordinal)", m.ordinal)
	}
}

func TestSetConditionReadinessContract(t *testing.T) {
	var conds []metav1.Condition
	old := metav1.NewTime(time.Now().Add(-time.Hour))

	setCondition(&conds, metav1.Condition{
		Type: cachev1beta1.ConditionAvailable, Status: metav1.ConditionTrue,
		Reason: "Ready", Message: "a", ObservedGeneration: 1, LastTransitionTime: old,
	})
	if len(conds) != 1 || !conds[0].LastTransitionTime.Time.Equal(old.Time) {
		t.Fatalf("initial LastTransitionTime = %v, want %v", conds[0].LastTransitionTime, old)
	}

	// Same Status, but Message/ObservedGeneration advance and a fresh timestamp
	// is offered. The readiness contract: LastTransitionTime must NOT move (no
	// flap), while the other fields reconcile to the latest values.
	setCondition(&conds, metav1.Condition{
		Type: cachev1beta1.ConditionAvailable, Status: metav1.ConditionTrue,
		Reason: "Ready", Message: "b", ObservedGeneration: 2, LastTransitionTime: metav1.Now(),
	})
	if !conds[0].LastTransitionTime.Time.Equal(old.Time) {
		t.Errorf("LastTransitionTime flapped without a status change: %v != %v", conds[0].LastTransitionTime, old)
	}
	if conds[0].Message != "b" {
		t.Errorf("Message = %q, want b", conds[0].Message)
	}
	if conds[0].ObservedGeneration != 2 {
		t.Errorf("ObservedGeneration = %d, want 2 (must advance even without a status flip)", conds[0].ObservedGeneration)
	}

	// A real status flip advances LastTransitionTime.
	setCondition(&conds, metav1.Condition{
		Type: cachev1beta1.ConditionAvailable, Status: metav1.ConditionFalse,
		Reason: "PodsNotReady", Message: "c", ObservedGeneration: 3, LastTransitionTime: metav1.Now(),
	})
	if conds[0].LastTransitionTime.Time.Equal(old.Time) {
		t.Errorf("LastTransitionTime should advance on a status flip")
	}
	if conds[0].Status != metav1.ConditionFalse {
		t.Errorf("Status = %v, want False", conds[0].Status)
	}
}

// Job pods carry the data pod labels. If the data PDB selects them, the
// disruption controller cannot compute the expected pod count (a Job has no
// scale subresource), the PDB fails to sync and no data pod can be evicted.
func TestDataPDBSkipsJobPods(t *testing.T) {
	cases := []struct {
		name      string
		topology  cachev1beta1.Topology
		podLabels map[string]string
	}{
		{name: "Replication", topology: cachev1beta1.TopologyReplication},
		{name: "Sentinel", topology: cachev1beta1.TopologySentinel},
		// spec.podLabels may set the Job label: data pods must stay protected.
		{name: "Sentinel/podLabels", topology: cachev1beta1.TopologySentinel,
			podLabels: map[string]string{batchv1.JobNameLabel: "custom"}},
	}
	for _, tc := range cases {
		topology := tc.topology
		t.Run(tc.name, func(t *testing.T) {
			vc := minimalCR()
			vc.Spec.Topology = topology
			vc.Spec.PodLabels = tc.podLabels
			if topology == cachev1beta1.TopologySentinel {
				vc.Spec.Sentinel = &cachev1beta1.SentinelSpec{Replicas: 3, Quorum: 2}
			}
			vc.Spec.Backup = &cachev1beta1.BackupSpec{
				Enabled:  true,
				Schedule: "0 3 * * *",
				S3:       &cachev1beta1.S3Spec{Bucket: "b", Region: "r", CredentialsSecret: "s"},
			}
			sel, err := metav1.LabelSelectorAsSelector(buildPDB(vc).Spec.Selector)
			if err != nil {
				t.Fatalf("PDB selector: %v", err)
			}

			dataPod := labels.Set{appsv1.StatefulSetPodNameLabel: vc.Name + "-0"}
			maps.Copy(dataPod, buildStatefulSet(vc, "h", false).Spec.Template.Labels)
			if !sel.Matches(dataPod) {
				t.Errorf("data PDB does not select data pod %v", dataPod)
			}

			// The Job controller adds the job-name labels to the pods it creates.
			jobPod := labels.Set{batchv1.JobNameLabel: "test-backup-1", "job-name": "test-backup-1"}
			maps.Copy(jobPod, buildBackupCronJob(vc, "test-backup").Spec.JobTemplate.Spec.Template.Labels)
			if sel.Matches(jobPod) {
				t.Errorf("data PDB selects backup Job pod %v", jobPod)
			}
		})
	}
}

func TestBuildPDBHonoursSpec(t *testing.T) {
	vc := minimalCR()
	vc.Spec.Replicas = 3
	pdb := buildPDB(vc)
	if pdb.Spec.MaxUnavailable == nil || pdb.Spec.MaxUnavailable.IntVal != 1 {
		t.Errorf("default PDB MaxUnavailable should be 1, got %+v", pdb.Spec.MaxUnavailable)
	}

	// MinAvailable wins over default MaxUnavailable when set.
	minVal := intstr.FromInt(2)
	vc.Spec.PodDisruptionBudget = &cachev1beta1.PDBSpec{Enabled: new(true), MinAvailable: &minVal}
	pdb = buildPDB(vc)
	if pdb.Spec.MinAvailable == nil || pdb.Spec.MaxUnavailable != nil {
		t.Errorf("MinAvailable should be set and MaxUnavailable cleared; got min=%v max=%v",
			pdb.Spec.MinAvailable, pdb.Spec.MaxUnavailable)
	}
}

// jobScript returns the /bin/sh -c script of the Job's single container.
func jobScript(job *batchv1.Job) string {
	cmd := job.Spec.Template.Spec.Containers[0].Command
	return cmd[len(cmd)-1]
}

func TestBuildScaleUpJobRebalanceGatedByAutoReshard(t *testing.T) {
	mk := func(auto bool) string {
		vc := &cachev1beta1.ValkeyCluster{
			ObjectMeta: metav1.ObjectMeta{Name: "c", Namespace: "ns"},
			Spec: cachev1beta1.ValkeyClusterSpec{
				Topology:    cachev1beta1.TopologyCluster,
				Image:       "valkey/valkey:9.0",
				Shards:      ptr.To[int32](6),
				AutoReshard: new(auto),
			},
			Status: cachev1beta1.ValkeyClusterStatus{LastAppliedReplicas: 3},
		}
		return jobScript(buildScaleUpJob(vc, "", "c-scaleup"))
	}
	if s := mk(true); !strings.Contains(s, "--cluster add-node") {
		t.Errorf("scale-up must add-node; script:\n%s", s)
	}
	if s := mk(true); !strings.Contains(s, "--cluster rebalance") || !strings.Contains(s, "--cluster-use-empty-masters") {
		t.Errorf("autoReshard=true scale-up must rebalance empty masters; script:\n%s", s)
	}
	// Regression: the rebalance must retry until every master owns slots
	// (cluster_size reaches the shard count). A single rebalance run can race
	// the gossip propagation of freshly-added empty masters and no-op with
	// "No rebalancing needed", silently leaving the new nodes empty. The loop
	// keyed on cluster_size guards against that.
	if s := mk(true); !strings.Contains(s, "cluster_size:") || !strings.Contains(s, "want_masters=6") {
		t.Errorf("autoReshard scale-up must loop rebalance until cluster_size >= shards; script:\n%s", s)
	}
	if s := mk(false); strings.Contains(s, "--cluster rebalance") {
		t.Errorf("autoReshard=false scale-up must NOT rebalance; script:\n%s", s)
	}
}

func TestBuildScaleDownJobRebalanceGatedByAutoReshard(t *testing.T) {
	mk := func(auto bool) string {
		vc := &cachev1beta1.ValkeyCluster{
			ObjectMeta: metav1.ObjectMeta{Name: "c", Namespace: "ns"},
			Spec: cachev1beta1.ValkeyClusterSpec{
				Topology:    cachev1beta1.TopologyCluster,
				Image:       "valkey/valkey:9.0",
				Shards:      ptr.To[int32](3),
				AutoReshard: new(auto),
			},
			Status: cachev1beta1.ValkeyClusterStatus{LastAppliedReplicas: 6},
		}
		return jobScript(buildScaleDownJob(vc, "", "c-scaledown"))
	}
	// Reshard-away + del-node happen regardless of autoReshard — that's the
	// data-safe teardown of leaving masters.
	if s := mk(false); !strings.Contains(s, "--cluster reshard") || !strings.Contains(s, "--cluster del-node") {
		t.Errorf("scale-down must reshard-away and del-node; script:\n%s", s)
	}
	if s := mk(true); !strings.Contains(s, "--cluster rebalance") {
		t.Errorf("autoReshard=true scale-down must rebalance survivors; script:\n%s", s)
	}
	if s := mk(false); strings.Contains(s, "--cluster rebalance") {
		t.Errorf("autoReshard=false scale-down must NOT rebalance; script:\n%s", s)
	}
}

// TestReshardScriptsUseASMFlag verifies the C3/ASM wiring (ADR 0001): every
// reshard path detects the Valkey version at runtime and appends $ASM_FLAG to the
// rebalance/reshard calls, so on 9.1+ slot moves go through Atomic Slot Migration
// (CLUSTER MIGRATESLOTS) instead of the interruptible key-by-key MIGRATE. The flag
// is empty on < 9.1, keeping the classic path.
func TestValkeyImageAtLeast(t *testing.T) {
	tests := []struct {
		image    string
		maj, min int
		want     bool
	}{
		{"valkey/valkey:8.0", 9, 0, false},
		{"valkey/valkey:8.0", 9, 1, false},
		{"valkey/valkey:9.0", 9, 0, true},
		{"valkey/valkey:9.0", 9, 1, false},
		{"valkey/valkey:9.1", 9, 1, true},
		{"valkey/valkey:9.1.0", 9, 1, true},
		{"valkey/valkey:10.0", 9, 1, true},
		{"valkey/valkey:9", 9, 0, true},  // bare major == x.0
		{"valkey/valkey:9", 9, 1, false}, // 9.0 < 9.1
		// Registry host:port prefix must not be mistaken for the tag.
		{"valkey/valkey:9.1.0", 9, 1, true},
		{"myreg:5000/valkey/valkey:9.1", 9, 1, true},
		{"myreg:5000/valkey/valkey", 9, 1, false}, // no tag
		// Unparseable → conservative false (never emit a directive that could
		// fatal a pod that turns out to be old).
		{"valkey/valkey:latest", 9, 1, false},
		{"valkey/valkey@sha256:deadbeef", 9, 1, false},
		{"valkey/valkey:9.1-rc1", 9, 1, true},
	}
	for _, tc := range tests {
		if got := valkeyImageAtLeast(tc.image, tc.maj, tc.min); got != tc.want {
			t.Errorf("valkeyImageAtLeast(%q, %d, %d) = %v, want %v", tc.image, tc.maj, tc.min, got, tc.want)
		}
	}
}

// TestRenderValkeyConfVersionGatedDirectives covers the upstream-sourced 9.x
// resilience config (lesson_upstream_contrib): cluster-allow-replica-migration is
// version-agnostic; shutdown-on-sigterm failover needs >= 9.0; tls-auto-reload
// needs >= 9.1 + TLS. Emitting a 9.x directive/value on 8.x fatals the pod, so the
// gate is load-bearing.
func TestRenderValkeyConfVersionGatedDirectives(t *testing.T) {
	mk := func(image string, tls bool) *cachev1beta1.ValkeyCluster {
		vc := minimalCR()
		vc.Spec.Topology = cachev1beta1.TopologyCluster
		vc.Spec.Shards = ptr.To[int32](3)
		vc.Spec.Image = image
		if tls {
			vc.Spec.TLS = &cachev1beta1.TLSSpec{Enabled: true}
		}
		return vc
	}
	// cluster-allow-replica-migration no — every Cluster, any version (closes the
	// C3/C4 emptied-primary auto-demote race).
	for _, img := range []string{"valkey/valkey:8.0", "valkey/valkey:9.1"} {
		if !strings.Contains(renderValkeyConf(mk(img, false)), "cluster-allow-replica-migration no") {
			t.Errorf("%s: must always disable replica auto-migration for Cluster", img)
		}
	}
	// shutdown-on-sigterm failover — only >= 9.0 (8.x fatals on the value).
	if c := renderValkeyConf(mk("valkey/valkey:8.0", false)); strings.Contains(c, "shutdown-on-sigterm") {
		t.Errorf("8.0 must NOT set shutdown-on-sigterm failover (fatal on 8.x)\n%s", c)
	}
	if c := renderValkeyConf(mk("valkey/valkey:9.0", false)); !strings.Contains(c, "shutdown-on-sigterm failover") {
		t.Errorf("9.0 must set shutdown-on-sigterm failover\n%s", c)
	}
	// tls-auto-reload-interval — only >= 9.1 AND TLS on.
	if c := renderValkeyConf(mk("valkey/valkey:9.1", false)); strings.Contains(c, "tls-auto-reload-interval") {
		t.Errorf("no TLS → no tls-auto-reload-interval\n%s", c)
	}
	if c := renderValkeyConf(mk("valkey/valkey:9.0", true)); strings.Contains(c, "tls-auto-reload-interval") {
		t.Errorf("9.0 (< 9.1) must NOT set tls-auto-reload-interval (fatal on 9.0)\n%s", c)
	}
	if c := renderValkeyConf(mk("valkey/valkey:9.1", true)); !strings.Contains(c, "tls-auto-reload-interval 3600") {
		t.Errorf("9.1 + TLS must set tls-auto-reload-interval\n%s", c)
	}
	// Non-Cluster topology gets none of the cluster-* directives.
	std := minimalCR()
	std.Spec.Image = "valkey/valkey:9.1"
	if c := renderValkeyConf(std); strings.Contains(c, "shutdown-on-sigterm") || strings.Contains(c, "cluster-allow-replica-migration") {
		t.Errorf("non-Cluster must not get cluster directives\n%s", c)
	}
}

// cluster-config-save-behavior best-effort — only Cluster + memory-backed data
// dir + Valkey >= 9.1 (older Valkey fatals on the unknown directive). Keeps the
// safe `sync` default on durable PVCs.
func TestRenderValkeyConfClusterConfigSaveBehavior(t *testing.T) {
	mk := func(topo cachev1beta1.Topology, image string, memory bool) *cachev1beta1.ValkeyCluster {
		vc := minimalCR()
		vc.Spec.Topology = topo
		vc.Spec.Shards = ptr.To[int32](3)
		vc.Spec.Image = image
		if memory {
			vc.Spec.Storage = &cachev1beta1.StorageSpec{Medium: "Memory"}
		}
		return vc
	}
	const want = "cluster-config-save-behavior best-effort"
	if c := renderValkeyConf(mk(cachev1beta1.TopologyCluster, "valkey/valkey:9.1", true)); !strings.Contains(c, want) {
		t.Errorf("Cluster + memory + 9.1 must set %q\n%s", want, c)
	}
	// gate: 8.x fatals on the directive.
	if c := renderValkeyConf(mk(cachev1beta1.TopologyCluster, "valkey/valkey:8.0", true)); strings.Contains(c, want) {
		t.Errorf("8.0 must NOT set %q (fatal on 8.x)\n%s", want, c)
	}
	// durable PVC (no memory storage) keeps the safe sync default.
	if c := renderValkeyConf(mk(cachev1beta1.TopologyCluster, "valkey/valkey:9.1", false)); strings.Contains(c, want) {
		t.Errorf("PVC-backed Cluster must keep sync (no %q)\n%s", want, c)
	}
	// non-Cluster has no cluster-config file at all.
	if c := renderValkeyConf(mk(cachev1beta1.TopologyReplication, "valkey/valkey:9.1", true)); strings.Contains(c, want) {
		t.Errorf("non-Cluster must not set %q\n%s", want, c)
	}
}

// hash-seed — pinned per cluster from the CR UID on Valkey >= 9.1, so SCAN
// results agree across a primary and its replicas and survive pod replacement.
func TestRenderValkeyConfHashSeed(t *testing.T) {
	mk := func(image, uid string) *cachev1beta1.ValkeyCluster {
		vc := minimalCR()
		vc.Spec.Image = image
		vc.UID = types.UID(uid)
		return vc
	}
	const uid = "3f2b1c4d-0000-4000-8000-abcdefabcdef"
	c := renderValkeyConf(mk("valkey/valkey:9.1", uid))
	if !strings.Contains(c, `hash-seed "`+uid+`"`) {
		t.Errorf("9.1 must pin hash-seed from the CR UID\n%s", c)
	}
	// stable across renders: an immutable directive must not drift per pod/restart
	if c2 := renderValkeyConf(mk("valkey/valkey:9.1", uid)); c2 != c {
		t.Error("hash-seed render must be deterministic for the same CR")
	}
	// gate: 8.x fatals on the unknown directive.
	if c := renderValkeyConf(mk("valkey/valkey:8.0", uid)); strings.Contains(c, "hash-seed") {
		t.Errorf("8.0 must NOT set hash-seed (fatal on 8.x)\n%s", c)
	}
	// no UID (bare object) → nothing to derive a stable seed from.
	if c := renderValkeyConf(mk("valkey/valkey:9.1", "")); strings.Contains(c, "hash-seed") {
		t.Errorf("empty UID must not render hash-seed\n%s", c)
	}
}

// shutdown-on-sigterm: Durable Cluster additionally refuses an unsafe exit
// (`safe`); Cache stays on `failover` alone (availability-first, must not stall
// a drain). Both are 9.0+.
func TestRenderValkeyConfShutdownSafe(t *testing.T) {
	mk := func(profile cachev1beta1.Profile, image string) *cachev1beta1.ValkeyCluster {
		vc := minimalCR()
		vc.Spec.Topology = cachev1beta1.TopologyCluster
		vc.Spec.Shards = ptr.To[int32](3)
		vc.Spec.Profile = profile
		vc.Spec.Image = image
		return vc
	}
	if c := renderValkeyConf(mk(cachev1beta1.ProfileDurable, "valkey/valkey:9.0")); !strings.Contains(c, "shutdown-on-sigterm failover safe") {
		t.Errorf("Durable Cluster on 9.0 must add the safe token\n%s", c)
	}
	cache := renderValkeyConf(mk(cachev1beta1.ProfileCache, "valkey/valkey:9.0"))
	if !strings.Contains(cache, "shutdown-on-sigterm failover\n") || strings.Contains(cache, "failover safe") {
		t.Errorf("Cache must stay on failover alone (safe would stall a drain)\n%s", cache)
	}
	// gate: neither token exists on 8.x.
	if c := renderValkeyConf(mk(cachev1beta1.ProfileDurable, "valkey/valkey:8.0")); strings.Contains(c, "shutdown-on-sigterm") {
		t.Errorf("8.0 must NOT set shutdown-on-sigterm\n%s", c)
	}
}

// log-format — opt-in via spec.logging.format, gated on Valkey >= 9.1.
func TestRenderValkeyConfLogFormat(t *testing.T) {
	mk := func(image, format string) *cachev1beta1.ValkeyCluster {
		vc := minimalCR()
		vc.Spec.Image = image
		if format != "" {
			vc.Spec.Logging = &cachev1beta1.LoggingSpec{Format: format}
		}
		return vc
	}
	if c := renderValkeyConf(mk("valkey/valkey:9.1", "json")); !strings.Contains(c, "log-format json") {
		t.Errorf("9.1 + logging.format=json must set log-format json\n%s", c)
	}
	// gate: unsupported value fatals older servers.
	if c := renderValkeyConf(mk("valkey/valkey:8.0", "json")); strings.Contains(c, "log-format") {
		t.Errorf("8.0 must NOT set log-format (fatal on 8.x)\n%s", c)
	}
	// unset → operator renders nothing (Valkey default).
	if c := renderValkeyConf(mk("valkey/valkey:9.1", "")); strings.Contains(c, "log-format") {
		t.Errorf("no logging.format → no log-format directive\n%s", c)
	}
}

// clusterShutdownGracePeriod / TerminationGracePeriodSeconds — set for Cluster on
// Valkey >= 9.0 (graceful SIGTERM failover budget), nil otherwise.
func TestClusterShutdownGracePeriod(t *testing.T) {
	mk := func(topo cachev1beta1.Topology, image string) *cachev1beta1.ValkeyCluster {
		vc := minimalCR()
		vc.Spec.Topology = topo
		vc.Spec.Shards = ptr.To[int32](3)
		vc.Spec.Image = image
		return vc
	}
	cases := []struct {
		name    string
		vc      *cachev1beta1.ValkeyCluster
		wantSet bool
	}{
		{"cluster 9.0 set", mk(cachev1beta1.TopologyCluster, "valkey/valkey:9.0"), true},
		{"cluster 9.1 set", mk(cachev1beta1.TopologyCluster, "valkey/valkey:9.1"), true},
		{"cluster 8.0 nil (no graceful failover)", mk(cachev1beta1.TopologyCluster, "valkey/valkey:8.0"), false},
		{"replication 9.1 nil", mk(cachev1beta1.TopologyReplication, "valkey/valkey:9.1"), false},
		{"standalone 9.1 nil", mk(cachev1beta1.TopologyStandalone, "valkey/valkey:9.1"), false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := clusterShutdownGracePeriod(tc.vc)
			if tc.wantSet {
				if got == nil || *got != clusterShutdownGraceSeconds {
					t.Fatalf("want %ds, got %v", clusterShutdownGraceSeconds, got)
				}
			} else if got != nil {
				t.Fatalf("want nil grace period, got %v", *got)
			}
			// the value must reach the StatefulSet PodSpec.
			sts := buildStatefulSet(tc.vc, "", false)
			ps := sts.Spec.Template.Spec.TerminationGracePeriodSeconds
			if tc.wantSet && (ps == nil || *ps != clusterShutdownGraceSeconds) {
				t.Fatalf("PodSpec TerminationGracePeriodSeconds = %v, want %d", ps, clusterShutdownGraceSeconds)
			}
			if !tc.wantSet && ps != nil {
				t.Fatalf("PodSpec TerminationGracePeriodSeconds = %v, want nil", *ps)
			}
		})
	}
}

func TestRenderValkeyConfReplicaValidityFactor(t *testing.T) {
	mk := func(profile cachev1beta1.Profile, topo cachev1beta1.Topology, image string) *cachev1beta1.ValkeyCluster {
		vc := minimalCR()
		vc.Spec.Topology = topo
		vc.Spec.Shards = ptr.To[int32](3)
		vc.Spec.Profile = profile
		if image != "" {
			vc.Spec.Image = image
		}
		return vc
	}

	// Cache is availability-first: disable the replica-validity gate so a stale
	// replica can still win an election (avoids a stuck shard). Any Valkey
	// version — old, stable directive, no version gate.
	for _, img := range []string{"valkey/valkey:8.0", "valkey/valkey:9.1"} {
		if c := renderValkeyConf(mk(cachev1beta1.ProfileCache, cachev1beta1.TopologyCluster, img)); !strings.Contains(c, "cluster-replica-validity-factor 0") {
			t.Errorf("%s Cache/Cluster must set cluster-replica-validity-factor 0\n%s", img, c)
		}
	}

	// Durable keeps the default gate (nothing emitted): promoting an
	// arbitrarily-stale replica would silently lose acknowledged writes.
	if c := renderValkeyConf(mk(cachev1beta1.ProfileDurable, cachev1beta1.TopologyCluster, "")); strings.Contains(c, "cluster-replica-validity-factor") {
		t.Errorf("Durable/Cluster must NOT override the validity gate\n%s", c)
	}

	// Only Cluster topology gets the directive.
	if c := renderValkeyConf(mk(cachev1beta1.ProfileCache, cachev1beta1.TopologyReplication, "")); strings.Contains(c, "cluster-replica-validity-factor") {
		t.Errorf("non-Cluster must not get cluster-replica-validity-factor\n%s", c)
	}

	// spec.config overrides the operator default (rendered last → wins).
	over := mk(cachev1beta1.ProfileCache, cachev1beta1.TopologyCluster, "")
	over.Spec.Config = map[string]string{"cluster-replica-validity-factor": "10"}
	if c := renderValkeyConf(over); !strings.Contains(c, "cluster-replica-validity-factor 10") {
		t.Errorf("spec.config must be able to override the validity factor\n%s", c)
	}
}

func TestReshardScriptsUseASMFlag(t *testing.T) {
	mkVC := func(perShard bool) *cachev1beta1.ValkeyCluster {
		vc := &cachev1beta1.ValkeyCluster{
			ObjectMeta: metav1.ObjectMeta{Name: "c", Namespace: "ns"},
			Spec: cachev1beta1.ValkeyClusterSpec{
				Topology:    cachev1beta1.TopologyCluster,
				Image:       "valkey/valkey:9.1",
				Shards:      ptr.To[int32](3),
				AutoReshard: new(true),
			},
			Status: cachev1beta1.ValkeyClusterStatus{LastAppliedReplicas: 6},
		}
		if perShard {
			vc.Spec.PerShardWorkload = new(true)
		}
		return vc
	}
	// The runtime gate must key on valkey_version >= 9.1 and yield the CLI flag.
	assertSnippet := func(t *testing.T, label, s string) {
		t.Helper()
		for _, want := range []string{
			`ASM_FLAG=""`,
			"valkey_version",
			"--cluster-use-atomic-slot-migration",
			"$ASM_FLAG",
		} {
			if !strings.Contains(s, want) {
				t.Errorf("%s: missing %q\n%s", label, want, s)
			}
		}
	}

	// Single-STS scale-up (rebalance), scale-down (reshard + survivor rebalance),
	// manual reshard.
	up := mkVC(false)
	up.Status.LastAppliedReplicas = 3
	assertSnippet(t, "scale-up", jobScript(buildScaleUpJob(up, "", "c-up")))
	assertSnippet(t, "scale-down", jobScript(buildScaleDownJob(mkVC(false), "", "c-down")))
	assertSnippet(t, "manual-reshard", jobScript(buildReshardJob(mkVC(false), "", "c-reshard")))

	// Per-shard (ADR 0005) scale-up and scale-down go through the shard scripts.
	psUp := mkVC(true)
	psUp.Status.LastAppliedReplicas = 3
	assertSnippet(t, "per-shard scale-up", jobScript(buildScaleUpJob(psUp, "", "c-up")))
	assertSnippet(t, "per-shard scale-down", jobScript(buildScaleDownJob(mkVC(true), "", "c-down")))

	// The flag must ride ON the rebalance/reshard call, not float loose.
	down := jobScript(buildScaleDownJob(mkVC(false), "", "c-down"))
	if !strings.Contains(down, "--cluster-slots 16384$ASM_FLAG") {
		t.Errorf("scale-down reshard must append $ASM_FLAG to the reshard call:\n%s", down)
	}
}

// Regression for the cha-02 scale-down data-loss: the leaving-node entries must
// be bare FQDNs (no :port), or the `$2 ~ p` match against CLUSTER NODES never
// fires, the node is silently "skipped", and the Job exits 0 without resharding
// — after which the operator shrinks the StatefulSet and deletes a pod that
// still owns slots. The script must also (a) target pod-0's own id (`myself`)
// for the reshard, never a leaving node, and (b) refuse del-node while the node
// still owns slots.
func TestBuildScaleDownJobIsDataSafe(t *testing.T) {
	vc := &cachev1beta1.ValkeyCluster{
		ObjectMeta: metav1.ObjectMeta{Name: "c", Namespace: "ns"},
		Spec: cachev1beta1.ValkeyClusterSpec{
			Topology: cachev1beta1.TopologyCluster,
			Image:    "valkey/valkey:8.0",
			Shards:   ptr.To[int32](3),
		},
		Status: cachev1beta1.ValkeyClusterStatus{LastAppliedReplicas: 5},
	}
	s := jobScript(buildScaleDownJob(vc, "", "c-scaledown"))

	// Leaving hosts (ordinals 3,4) must be bare FQDNs with NO :port suffix, or
	// the `$2 ~ p` match against CLUSTER NODES never fires. (The cluster contact
	// endpoint c-0:port legitimately keeps its port — that's the reshard/del-node
	// target, not a match pattern.)
	if !strings.Contains(s, "c-3.c-headless.ns.svc.cluster.local") ||
		!strings.Contains(s, "c-4.c-headless.ns.svc.cluster.local") {
		t.Errorf("scale-down 5->3 must target leaving ordinals 3 and 4; script:\n%s", s)
	}
	if strings.Contains(s, "c-3.c-headless.ns.svc.cluster.local:") ||
		strings.Contains(s, "c-4.c-headless.ns.svc.cluster.local:") {
		t.Errorf("leaving hosts must be bare FQDNs (no :port) so the CLUSTER NODES match fires; script:\n%s", s)
	}
	// Reshard target is pod-0's own (myself) id — never a leaving master.
	if !strings.Contains(s, "awk '/myself/ {print $1; exit}'") {
		t.Errorf("reshard target must be pod-0's own (myself) id; script:\n%s", s)
	}
	// Safety gate: never del-node a master that still owns slots.
	if !strings.Contains(s, "still owns slots") || !strings.Contains(s, "refusing del-node") {
		t.Errorf("scale-down must refuse del-node while the node still owns slots; script:\n%s", s)
	}
}

func assertContainerRestricted(t *testing.T, who string, sc *corev1.SecurityContext) {
	t.Helper()
	if sc == nil {
		t.Errorf("%s: nil container securityContext", who)
		return
	}
	if sc.AllowPrivilegeEscalation == nil || *sc.AllowPrivilegeEscalation {
		t.Errorf("%s: allowPrivilegeEscalation must be false", who)
	}
	if sc.RunAsNonRoot == nil || !*sc.RunAsNonRoot {
		t.Errorf("%s: runAsNonRoot must be true", who)
	}
	if sc.SeccompProfile == nil || sc.SeccompProfile.Type != corev1.SeccompProfileTypeRuntimeDefault {
		t.Errorf("%s: seccompProfile must be RuntimeDefault", who)
	}
	dropsAll := false
	if sc.Capabilities != nil {
		for _, c := range sc.Capabilities.Drop {
			if c == "ALL" {
				dropsAll = true
			}
		}
	}
	if !dropsAll {
		t.Errorf("%s: capabilities must drop ALL", who)
	}
}

func assertPodTemplateRestricted(t *testing.T, spec corev1.PodSpec) {
	t.Helper()
	ps := spec.SecurityContext
	if ps == nil {
		t.Fatal("nil pod securityContext")
	}
	if ps.RunAsNonRoot == nil || !*ps.RunAsNonRoot {
		t.Error("pod runAsNonRoot must be true")
	}
	if ps.SeccompProfile == nil || ps.SeccompProfile.Type != corev1.SeccompProfileTypeRuntimeDefault {
		t.Error("pod seccompProfile must be RuntimeDefault")
	}
	if ps.RunAsUser == nil || *ps.RunAsUser != 1000 || ps.FSGroup == nil || *ps.FSGroup != 1000 {
		t.Error("pod must keep fsGroup/runAsUser 1000")
	}
	if len(spec.InitContainers) == 0 || len(spec.Containers) == 0 {
		t.Fatal("expected init + main containers")
	}
	for _, c := range spec.InitContainers {
		assertContainerRestricted(t, "init/"+c.Name, c.SecurityContext)
	}
	for _, c := range spec.Containers {
		assertContainerRestricted(t, c.Name, c.SecurityContext)
	}
}

func TestPodAndContainerSecurityContextRestrictedDefaults(t *testing.T) {
	// Main StatefulSet, metrics on so the exporter sidecar is covered too.
	vc := minimalCR()
	vc.Spec.Metrics = &cachev1beta1.MetricsSpec{Enabled: true}
	sts := buildStatefulSet(vc, "h", false)
	if got := len(sts.Spec.Template.Spec.Containers); got < 2 {
		t.Fatalf("expected valkey + exporter containers, got %d", got)
	}
	assertPodTemplateRestricted(t, sts.Spec.Template.Spec)

	// Sentinel StatefulSet.
	assertPodTemplateRestricted(t, buildSentinelStatefulSet(sentinelCR(), false).Spec.Template.Spec)

	// User-provided contexts replace the defaults verbatim.
	custom := minimalCR()
	custom.Spec.PodSecurityContext = &corev1.PodSecurityContext{RunAsUser: ptr.To[int64](2000)}
	custom.Spec.ContainerSecurityContext = &corev1.SecurityContext{Privileged: new(true)}
	cs := buildStatefulSet(custom, "h", false)
	if ps := cs.Spec.Template.Spec.SecurityContext; ps == nil || ps.RunAsUser == nil || *ps.RunAsUser != 2000 {
		t.Errorf("user podSecurityContext not honored: %+v", ps)
	}
	for _, c := range cs.Spec.Template.Spec.Containers {
		if c.SecurityContext == nil || c.SecurityContext.Privileged == nil || !*c.SecurityContext.Privileged {
			t.Errorf("%s: user containerSecurityContext not honored", c.Name)
		}
	}
}

func TestRenderInitScriptReseedsDefaultUserOnPasswordChange(t *testing.T) {
	std := minimalCR()
	std.Spec.Auth = &cachev1beta1.AuthSpec{Enabled: new(true)}
	s := renderInitScript(std)
	for _, want := range []string{
		`grep -q "^user default on #$PW_HASH "`,                // re-seed unless the line already carries the new hash
		`grep -vE "^user (default|sentinel-user|replicator) "`, // preserve other ACL users while replacing operator-managed ones
		dataMountPath + "/users.acl.new",                       // rewrite via a temp file
	} {
		if !strings.Contains(s, want) {
			t.Errorf("init script missing re-seed-on-change logic %q\n%s", want, s)
		}
	}
	// A replicating topology (minimalCR is Replication) re-seeds the replication
	// user on a password change too.
	if !strings.Contains(s, `echo "user replicator on #$PW_HASH `+replicationACLCommands+`" >> `+dataMountPath+"/users.acl.new") {
		t.Errorf("init must re-seed the replication ACL user on a password change\n%s", s)
	}
	// Sentinel must re-seed its dedicated ACL user too; it also carries the password.
	sen := renderInitScript(sentinelCR())
	if !strings.Contains(sen, `echo "user sentinel-user on #$PW_HASH &* `+sentinelACLCommands+`" >> `+dataMountPath+"/users.acl.new") {
		t.Errorf("sentinel init must re-seed the sentinel ACL user on a password change\n%s", sen)
	}
}

// The dedicated replication user is seeded and wired as masteruser for every
// replicating topology (not Standalone), least-privilege vs the default user.
func TestRenderReplicationUser(t *testing.T) {
	mk := func(topo cachev1beta1.Topology) *cachev1beta1.ValkeyCluster {
		vc := minimalCR()
		vc.Spec.Topology = topo
		vc.Spec.Auth = &cachev1beta1.AuthSpec{Enabled: new(true)}
		if topo == cachev1beta1.TopologyCluster {
			vc.Spec.Shards = ptr.To[int32](3)
		}
		if topo == cachev1beta1.TopologySentinel {
			vc.Spec.Sentinel = &cachev1beta1.SentinelSpec{Replicas: 3}
		}
		return vc
	}
	seedLine := `echo "user replicator on #$PW_HASH ` + replicationACLCommands + `"`

	for _, topo := range []cachev1beta1.Topology{
		cachev1beta1.TopologyReplication, cachev1beta1.TopologyCluster, cachev1beta1.TopologySentinel,
	} {
		vc := mk(topo)
		conf := renderValkeyConf(vc)
		if !strings.Contains(conf, "masteruser replicator") {
			t.Errorf("%s: valkey.conf must set masteruser replicator\n%s", topo, conf)
		}
		if s := renderInitScript(vc); !strings.Contains(s, seedLine) {
			t.Errorf("%s: init must seed the replication user\n%s", topo, s)
		}
	}

	// Standalone has no replicas: no replication user, no masteruser.
	std := mk(cachev1beta1.TopologyStandalone)
	conf := renderValkeyConf(std)
	if strings.Contains(conf, "masteruser") {
		t.Errorf("Standalone must not set masteruser\n%s", conf)
	}
	if s := renderInitScript(std); strings.Contains(s, "user replicator") {
		t.Errorf("Standalone must not seed the replication user\n%s", s)
	}
	// The replication user carries NO key glob (no data access).
	if strings.Contains(seedLine, "~*") {
		t.Error("replication user must not be granted key access")
	}
}

// managedNonDefaultUsers drives which users password rotation re-keys, and
// isReservedACLUser protects them from the ValkeyACL reconciler.
func TestManagedNonDefaultUsersAndReserved(t *testing.T) {
	rep := minimalCR() // Replication
	if got := managedNonDefaultUsers(rep); len(got) != 1 ||
		got[0].name != replicationACLUser || got[0].rules != replicationACLCommands {
		t.Fatalf("Replication managed users = %+v", got)
	}

	sen := minimalCR()
	sen.Spec.Topology = cachev1beta1.TopologySentinel
	rules := map[string]string{}
	for _, u := range managedNonDefaultUsers(sen) {
		rules[u.name] = u.rules
	}
	if _, ok := rules[replicationACLUser]; !ok {
		t.Error("Sentinel must still re-key the replication user")
	}
	if r := rules[sentinelACLUser]; !strings.HasPrefix(r, "&* ") {
		t.Errorf("sentinel-user rules must keep the channel glob: %q", r)
	}

	std := minimalCR()
	std.Spec.Topology = cachev1beta1.TopologyStandalone
	if got := managedNonDefaultUsers(std); len(got) != 0 {
		t.Fatalf("Standalone must have no managed non-default users, got %+v", got)
	}

	for _, n := range []string{"default", replicationACLUser, sentinelACLUser} {
		if !isReservedACLUser(n) {
			t.Errorf("%q must be reserved", n)
		}
	}
	if isReservedACLUser("alice") {
		t.Error("a user-defined name must not be reserved")
	}
}

func TestRenderInitScriptIsValidShell(t *testing.T) {
	std := minimalCR()
	std.Spec.Auth = &cachev1beta1.AuthSpec{Enabled: new(true)}
	cl := minimalCR()
	cl.Spec.Topology = cachev1beta1.TopologyCluster
	cl.Spec.Shards = ptr.To[int32](3)
	mr := minimalCR()
	mr.Spec.ReplicateFrom = &cachev1beta1.ReplicateFromSpec{Host: "src", Port: 6379}
	cases := map[string]*cachev1beta1.ValkeyCluster{
		"standalone":  std,
		"sentinel":    sentinelCR(),
		"cluster":     cl,
		"multiregion": mr,
	}
	for name, vc := range cases {
		t.Run(name, func(t *testing.T) {
			f := filepath.Join(t.TempDir(), "init.sh")
			if err := os.WriteFile(f, []byte(renderInitScript(vc)), 0o600); err != nil {
				t.Fatal(err)
			}
			if out, err := exec.Command("sh", "-n", f).CombinedOutput(); err != nil {
				t.Fatalf("generated init script is not valid shell: %v\n%s", err, out)
			}
		})
	}
}

// spec.imagePullSecrets must reach every operator-managed pod, otherwise a
// private-registry image pulls fine for the data pods but a Job or the Sentinel
// STS is stuck in ImagePullBackOff.
func TestImagePullSecretsPropagateToEveryPod(t *testing.T) {
	secrets := []corev1.LocalObjectReference{{Name: "regcred"}, {Name: "mirror"}}
	withSecrets := func(vc *cachev1beta1.ValkeyCluster) *cachev1beta1.ValkeyCluster {
		vc.Spec.ImagePullSecrets = secrets
		return vc
	}

	cvc := withSecrets(minimalCR())
	cvc.Spec.Topology = cachev1beta1.TopologyCluster
	cvc.Spec.Shards = ptr.To[int32](3)
	cvc.Spec.ReplicasPerShard = ptr.To[int32](1)
	cvc.Status.LastAppliedReplicas = 8

	bvc := withSecrets(minimalCR())
	bvc.Spec.Backup = &cachev1beta1.BackupSpec{
		Enabled:  true,
		Schedule: "0 0 * * *",
		S3:       &cachev1beta1.S3Spec{Bucket: "b", Region: "r", CredentialsSecret: "creds"},
	}

	rvc := withSecrets(minimalCR())
	rvc.Spec.Topology = cachev1beta1.TopologyCluster
	rvc.Spec.Shards = ptr.To[int32](3)
	rvc.Spec.RestoreFrom = &cachev1beta1.RestoreSpec{
		SourceKey: "base-stamp-shard-{shard}.rdb",
		S3:        &cachev1beta1.S3Spec{Bucket: "bkt", Region: "r", CredentialsSecret: "c"},
	}

	pods := map[string]corev1.PodSpec{
		"statefulset": buildStatefulSet(withSecrets(minimalCR()), "h", false).Spec.Template.Spec,
		"shard":       buildShardStatefulSet(cvc, 0, "h", false).Spec.Template.Spec,
		"sentinel":    buildSentinelStatefulSet(withSecrets(sentinelCR()), false).Spec.Template.Spec,
		"bootstrap":   buildBootstrapJob(cvc, "pw", "b").Spec.Template.Spec,
		"scaleup":     buildScaleUpJob(cvc, "pw", "u").Spec.Template.Spec,
		"scaledown":   buildScaleDownJob(cvc, "pw", "d").Spec.Template.Spec,
		"reshard":     buildReshardJob(cvc, "pw", "r").Spec.Template.Spec,
		"pershard":    buildClusterOpJob(cvc, "n", "op", "pw", "echo hi").Spec.Template.Spec,
		"backup":      buildBackupCronJob(bvc, "b").Spec.JobTemplate.Spec.Template.Spec,
		"restore":     buildRestoreAssemblyJob(rvc, "pw", "r").Spec.Template.Spec,
	}
	for name, spec := range pods {
		t.Run(name, func(t *testing.T) {
			if !equality.Semantic.DeepEqual(spec.ImagePullSecrets, secrets) {
				t.Errorf("%s pod imagePullSecrets = %v, want %v", name, spec.ImagePullSecrets, secrets)
			}
		})
	}

	// Unset → no imagePullSecrets, so the StatefulSet applied-hash of existing
	// clusters is unchanged and upgrading the operator triggers no rollout.
	if got := buildStatefulSet(minimalCR(), "h", false).Spec.Template.Spec.ImagePullSecrets; got != nil {
		t.Errorf("imagePullSecrets must stay nil when unset, got %v", got)
	}
}

// spec.podLabels must reach every operator-managed pod: a label-based firewall
// that lets the backup pods reach the bucket is useless if the backup CronJob
// pods do not carry the label. The selectors must not take them. The CRD
// rejects keys under the operator's prefixes (envtest).
func TestPodLabelsPropagateToEveryPod(t *testing.T) {
	podLabels := map[string]string{"example.com/egress-s3": "allow"}
	withLabels := func(vc *cachev1beta1.ValkeyCluster) *cachev1beta1.ValkeyCluster {
		vc.Spec.PodLabels = podLabels
		return vc
	}

	cvc := withLabels(minimalCR())
	cvc.Spec.Topology = cachev1beta1.TopologyCluster
	cvc.Spec.Shards = ptr.To[int32](3)
	cvc.Spec.ReplicasPerShard = ptr.To[int32](1)
	cvc.Status.LastAppliedReplicas = 8

	bvc := withLabels(minimalCR())
	bvc.Spec.Backup = &cachev1beta1.BackupSpec{
		Enabled:  true,
		Schedule: "0 0 * * *",
		S3:       &cachev1beta1.S3Spec{Bucket: "b", Region: "r", CredentialsSecret: "creds"},
	}

	rvc := withLabels(minimalCR())
	rvc.Spec.Topology = cachev1beta1.TopologyCluster
	rvc.Spec.Shards = ptr.To[int32](3)
	rvc.Spec.RestoreFrom = &cachev1beta1.RestoreSpec{
		SourceKey: "base-stamp-shard-{shard}.rdb",
		S3:        &cachev1beta1.S3Spec{Bucket: "bkt", Region: "r", CredentialsSecret: "c"},
	}

	sts := buildStatefulSet(withLabels(minimalCR()), "h", false)
	shard := buildShardStatefulSet(cvc, 0, "h", false)
	sen := buildSentinelStatefulSet(withLabels(sentinelCR()), false)
	pods := map[string]map[string]string{
		"statefulset": sts.Spec.Template.Labels,
		"shard":       shard.Spec.Template.Labels,
		"sentinel":    sen.Spec.Template.Labels,
		"bootstrap":   buildBootstrapJob(cvc, "pw", "b").Spec.Template.Labels,
		"scaleup":     buildScaleUpJob(cvc, "pw", "u").Spec.Template.Labels,
		"scaledown":   buildScaleDownJob(cvc, "pw", "d").Spec.Template.Labels,
		"reshard":     buildReshardJob(cvc, "pw", "r").Spec.Template.Labels,
		"pershard":    buildClusterOpJob(cvc, "n", "op", "pw", "echo hi").Spec.Template.Labels,
		"backup":      buildBackupCronJob(bvc, "b").Spec.JobTemplate.Spec.Template.Labels,
		"restore":     buildRestoreAssemblyJob(rvc, "pw", "r").Spec.Template.Labels,
	}
	for name, got := range pods {
		t.Run(name, func(t *testing.T) {
			if got["example.com/egress-s3"] != "allow" {
				t.Errorf("%s pod labels = %v, want example.com/egress-s3=allow", name, got)
			}
		})
	}

	// The selectors keep the operator's labels only.
	for name, s := range map[string]*appsv1.StatefulSet{"statefulset": sts, "shard": shard, "sentinel": sen} {
		if _, ok := s.Spec.Selector.MatchLabels["example.com/egress-s3"]; ok {
			t.Errorf("%s selector must not take podLabels: %v", name, s.Spec.Selector.MatchLabels)
		}
	}

	// Unset → the labels are unchanged, so upgrading the operator triggers no
	// rollout.
	if got, want := buildStatefulSet(minimalCR(), "h", false).Spec.Template.Labels, labelsFor(minimalCR()); !equality.Semantic.DeepEqual(got, want) {
		t.Errorf("pod labels with podLabels unset = %v, want %v", got, want)
	}
}

// spec.metrics.imagePullPolicy applies to the exporter sidecar only; the Valkey
// containers keep spec.imagePullPolicy.
func TestMetricsImagePullPolicy(t *testing.T) {
	policies := func(vc *cachev1beta1.ValkeyCluster) map[string]corev1.PullPolicy {
		spec := buildStatefulSet(vc, "h", false).Spec.Template.Spec
		got := map[string]corev1.PullPolicy{}
		for _, c := range append(spec.InitContainers, spec.Containers...) {
			got[c.Name] = c.ImagePullPolicy
		}
		return got
	}

	set := minimalCR()
	set.Spec.Metrics = &cachev1beta1.MetricsSpec{Enabled: true, ImagePullPolicy: corev1.PullAlways}
	got := policies(set)
	if got[metricsPortName] != corev1.PullAlways {
		t.Errorf("exporter imagePullPolicy = %q, want %q", got[metricsPortName], corev1.PullAlways)
	}
	for _, name := range []string{"config-init", appValkey} {
		if got[name] != corev1.PullIfNotPresent {
			t.Errorf("%s imagePullPolicy = %q, want spec.imagePullPolicy %q", name, got[name], corev1.PullIfNotPresent)
		}
	}

	// Unset → no pull policy on the exporter, so the StatefulSet applied-hash of
	// existing clusters is unchanged and upgrading the operator triggers no rollout.
	unset := minimalCR()
	unset.Spec.Metrics = &cachev1beta1.MetricsSpec{Enabled: true}
	if p, ok := policies(unset)[metricsPortName]; !ok || p != "" {
		t.Errorf("exporter imagePullPolicy must stay empty when unset, got %q (present=%v)", p, ok)
	}
}

func TestClusterJobsHaveRestrictedSecurityContext(t *testing.T) {
	vc := minimalCR()
	vc.Spec.Topology = cachev1beta1.TopologyCluster
	vc.Spec.Shards = ptr.To[int32](3)
	vc.Spec.ReplicasPerShard = ptr.To[int32](1)
	vc.Status.LastAppliedReplicas = 8 // so scale-down has leaving nodes to render
	jobs := map[string]*batchv1.Job{
		"bootstrap": buildBootstrapJob(vc, "pw", "b"),
		"scaleup":   buildScaleUpJob(vc, "pw", "u"),
		"scaledown": buildScaleDownJob(vc, "pw", "d"),
		"reshard":   buildReshardJob(vc, "pw", "r"),
		"pershard":  buildClusterOpJob(vc, "n", "op", "pw", "echo hi"),
	}
	for name, j := range jobs {
		t.Run(name, func(t *testing.T) {
			spec := j.Spec.Template.Spec
			if spec.SecurityContext == nil || spec.SecurityContext.RunAsNonRoot == nil || !*spec.SecurityContext.RunAsNonRoot {
				t.Errorf("%s job pod must have a restricted pod securityContext", name)
			}
			if len(spec.Containers) == 0 {
				t.Fatalf("%s job has no containers", name)
			}
			for _, c := range spec.Containers {
				assertContainerRestricted(t, name+"/"+c.Name, c.SecurityContext)
			}
		})
	}
}

func TestBackupAndRestoreJobsHaveRestrictedSecurityContext(t *testing.T) {
	bvc := minimalCR()
	bvc.Spec.Backup = &cachev1beta1.BackupSpec{
		Enabled:  true,
		Schedule: "0 0 * * *",
		S3:       &cachev1beta1.S3Spec{Bucket: "b", Region: "r", CredentialsSecret: "creds"},
	}
	backupPod := buildBackupCronJob(bvc, "b").Spec.JobTemplate.Spec.Template.Spec

	shards := int32(3)
	rvc := minimalCR()
	rvc.Spec.Topology = cachev1beta1.TopologyCluster
	rvc.Spec.Shards = &shards
	rvc.Spec.RestoreFrom = &cachev1beta1.RestoreSpec{
		SourceKey: "base-stamp-shard-{shard}.rdb",
		S3:        &cachev1beta1.S3Spec{Bucket: "bkt", Region: "r", CredentialsSecret: "c"},
	}
	restorePod := buildRestoreAssemblyJob(rvc, "pw", "r").Spec.Template.Spec

	for name, spec := range map[string]corev1.PodSpec{"backup": backupPod, "restore": restorePod} {
		t.Run(name, func(t *testing.T) {
			if spec.SecurityContext == nil || spec.SecurityContext.RunAsNonRoot == nil || !*spec.SecurityContext.RunAsNonRoot {
				t.Errorf("%s pod must have a restricted pod securityContext", name)
			}
			for _, c := range spec.InitContainers {
				assertContainerRestricted(t, name+"/init/"+c.Name, c.SecurityContext)
			}
			for _, c := range spec.Containers {
				assertContainerRestricted(t, name+"/"+c.Name, c.SecurityContext)
			}
		})
	}

	// The aws-cli containers run non-root, so they need a writable HOME.
	hasHome := func(c corev1.Container) bool {
		for _, e := range c.Env {
			if e.Name == "HOME" && e.Value == "/tmp" {
				return true
			}
		}
		return false
	}
	if !hasHome(backupPod.Containers[0]) {
		t.Error("backup aws-cli (upload) container must set HOME=/tmp for non-root")
	}
	if !hasHome(restorePod.InitContainers[0]) {
		t.Error("restore aws-cli (fetch-manifest) container must set HOME=/tmp for non-root")
	}
}

// TestServicesTargetNamedPorts guards the Sentinel-topology label overlap: there
// the data pods and the Sentinel pods carry identical labels, so a Service selector
// cannot tell them apart. Each Service must target a named port that only its own
// pods declare, which keeps the other workload out of its EndpointSlices (no client
// traffic or metrics scrape lands on a pod that does not serve that port). Both
// workloads run an exporter here (metrics.sentinel), on differently named ports.
func TestServicesTargetNamedPorts(t *testing.T) {
	vc := &cachev1beta1.ValkeyCluster{
		ObjectMeta: metav1.ObjectMeta{Name: "s", Namespace: "ns"},
		Spec: cachev1beta1.ValkeyClusterSpec{
			Topology: cachev1beta1.TopologySentinel, Replicas: 3,
			Sentinel: &cachev1beta1.SentinelSpec{Replicas: 3, Quorum: 2},
			Metrics:  &cachev1beta1.MetricsSpec{Enabled: true, Sentinel: true},
		},
	}
	portNames := func(spec corev1.PodSpec) map[string]bool {
		out := map[string]bool{}
		for _, c := range spec.Containers {
			for _, p := range c.Ports {
				out[p.Name] = true
			}
		}
		return out
	}
	data := portNames(buildStatefulSet(vc, "h", false).Spec.Template.Spec)
	sentinel := portNames(buildSentinelStatefulSet(vc, false).Spec.Template.Spec)

	check := func(svc string, ports []corev1.ServicePort, own, other map[string]bool) {
		t.Helper()
		for _, p := range ports {
			if p.TargetPort.Type != intstr.String {
				t.Errorf("%s port %q targets a number, so it also routes to the other workload's pods", svc, p.Name)
				continue
			}
			if name := p.TargetPort.StrVal; !own[name] || other[name] {
				t.Errorf("%s targetPort %q: declared by its own pods=%v, by the other pods=%v", svc, name, own[name], other[name])
			}
		}
	}
	check("client", buildClientService(vc).Spec.Ports, data, sentinel)
	check("headless", buildHeadlessService(vc).Spec.Ports, data, sentinel)

	scheme := newTestScheme(t)
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(vc).Build()
	r := &ValkeyClusterReconciler{Client: c, Scheme: scheme}
	if err := r.ensureSentinelService(context.Background(), vc); err != nil {
		t.Fatalf("ensureSentinelService: %v", err)
	}
	var svc corev1.Service
	if err := c.Get(context.Background(), types.NamespacedName{Namespace: "ns", Name: sentinelStatefulSetName(vc)}, &svc); err != nil {
		t.Fatalf("get sentinel Service: %v", err)
	}
	check("sentinel", svc.Spec.Ports, sentinel, data)
}

// In the Sentinel topology the data pods and the Sentinel pods carry the same
// labels, so each pod must still land in exactly one budget, and the
// NetworkPolicy (which then covers the Sentinel pods too) must open their port.
func TestSentinelPDBsAndNetworkPolicy(t *testing.T) {
	vc := &cachev1beta1.ValkeyCluster{
		ObjectMeta: metav1.ObjectMeta{Name: "s", Namespace: "ns"},
		Spec: cachev1beta1.ValkeyClusterSpec{
			Topology: cachev1beta1.TopologySentinel, Replicas: 3,
			Sentinel: &cachev1beta1.SentinelSpec{Replicas: 3, Quorum: 2},
		},
	}
	data, sentinel := buildPDB(vc), buildSentinelPDB(vc)
	check := func(tmpl map[string]string, pod string, want *policyv1.PodDisruptionBudget) {
		t.Helper()
		set := labels.Set{appsv1.StatefulSetPodNameLabel: pod}
		maps.Copy(set, tmpl)
		for _, pdb := range []*policyv1.PodDisruptionBudget{data, sentinel} {
			sel, err := metav1.LabelSelectorAsSelector(pdb.Spec.Selector)
			if err != nil {
				t.Fatalf("PDB %s selector: %v", pdb.Name, err)
			}
			if got := sel.Matches(set); got != (pdb == want) {
				t.Errorf("PDB %s matches pod %s = %v, want %v", pdb.Name, pod, got, pdb == want)
			}
		}
	}
	for i := range 3 {
		check(buildStatefulSet(vc, "h", false).Spec.Template.Labels, fmt.Sprintf("s-%d", i), data)
		check(buildSentinelStatefulSet(vc, false).Spec.Template.Labels, fmt.Sprintf("s-sentinel-%d", i), sentinel)
	}

	opens := func(np *networkingv1.NetworkPolicy, port int32) bool {
		for _, p := range np.Spec.Ingress[0].Ports {
			if p.Port.IntValue() == int(port) {
				return true
			}
		}
		return false
	}
	if !opens(buildNetworkPolicy(vc), sentinelPort) {
		t.Errorf("Sentinel NetworkPolicy does not open %d", sentinelPort)
	}
	vc.Spec.TLS = &cachev1beta1.TLSSpec{Enabled: true}
	if !opens(buildNetworkPolicy(vc), sentinelTLSPort) {
		t.Errorf("Sentinel NetworkPolicy with TLS does not open %d", sentinelTLSPort)
	}
}
