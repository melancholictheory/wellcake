/*
Copyright 2026 The Wellcake Authors.
*/

package valkey

import (
	"testing"
)

func TestParseInfo(t *testing.T) {
	raw := "# Replication\r\nrole:slave\r\nmaster_host:web-0.web-headless.ns.svc\r\nmaster_port:6379\r\nslave_repl_offset:12345\r\n"
	got := ParseInfo(raw)
	if got["role"] != "slave" || got["master_port"] != "6379" || got["slave_repl_offset"] != "12345" {
		t.Errorf("ParseInfo = %v", got)
	}
}

func TestParseClusterNodesAndSlotsCount(t *testing.T) {
	raw := "id1 10.0.0.1:6379@16379,kv-0.kv-headless.ns.svc.cluster.local myself,master - 0 0 1 connected 0-5460 [100->-id2]\n" +
		"id2 10.0.0.2:6379@16379,kv-1.kv-headless.ns.svc.cluster.local slave id1 0 0 1 connected\n" +
		"id3 10.0.0.3:6379@16379,kv-2.kv-headless.ns.svc.cluster.local master,fail - 0 0 2 disconnected 5461\n"
	nodes := ParseClusterNodes(raw)
	if len(nodes) != 3 {
		t.Fatalf("len(nodes) = %d, want 3", len(nodes))
	}
	if !nodes[0].IsMaster() || !nodes[0].IsHealthy() || nodes[0].PodName != "kv-0" || SlotsCount(nodes[0].Slots) != 5461 {
		t.Errorf("node[0] = %+v", nodes[0])
	}
	if nodes[1].IsMaster() || nodes[1].MasterID != "id1" || !nodes[1].IsHealthy() {
		t.Errorf("node[1] = %+v", nodes[1])
	}
	if !nodes[2].IsMaster() || nodes[2].IsHealthy() || SlotsCount(nodes[2].Slots) != 1 {
		t.Errorf("node[2] = %+v", nodes[2])
	}
}

func TestParseSentinelMaster(t *testing.T) {
	resp2 := []any{"name", "mymaster", "down-after-milliseconds", "5000"}
	resp3 := map[any]any{"name": "mymaster", "down-after-milliseconds": "5000"}
	for name, in := range map[string]any{"resp2": resp2, "resp3": resp3} {
		got, err := ParseSentinelMaster(in)
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if got["down-after-milliseconds"] != "5000" {
			t.Errorf("%s: got %v", name, got)
		}
	}
	if _, err := ParseSentinelMaster("unexpected"); err == nil {
		t.Error("expected error for unexpected reply type")
	}
}
