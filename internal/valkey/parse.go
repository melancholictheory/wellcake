/*
Copyright 2026 The Wellcake Authors.
*/

package valkey

import (
	"fmt"
	"slices"
	"strconv"
	"strings"
)

// ParseInfo parses `INFO` or `CLUSTER INFO` key:value output into a flat map.
func ParseInfo(raw string) map[string]string {
	out := map[string]string{}
	for line := range strings.SplitSeq(raw, "\n") {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		if i := strings.Index(line, ":"); i > 0 {
			out[line[:i]] = strings.TrimSpace(line[i+1:])
		}
	}
	return out
}

// ClusterNode is the parsed form of one line of `CLUSTER NODES`.
type ClusterNode struct {
	ID        string
	PodName   string // extracted from the FQDN if it matches our stable naming
	Flags     []string
	MasterID  string // empty for masters
	Slots     []string
	LinkState string // "connected" | "disconnected"
}

// IsMaster reports whether the node carries the "master" flag.
func (n *ClusterNode) IsMaster() bool {
	return slices.Contains(n.Flags, "master")
}

// IsHealthy reports whether the node's link is connected and carries no failure flags.
func (n *ClusterNode) IsHealthy() bool {
	if n.LinkState != "connected" {
		return false
	}
	for _, f := range n.Flags {
		if f == "fail" || f == "fail?" || f == "noaddr" {
			return false
		}
	}
	return true
}

// ParseClusterNodes turns the raw `CLUSTER NODES` output into one entry per
// node. Transitional migrating/importing slot markers ("[N->-...]", "[N-<-...]")
// are ignored.
func ParseClusterNodes(raw string) []ClusterNode {
	var out []ClusterNode
	for line := range strings.SplitSeq(strings.TrimSpace(raw), "\n") {
		fields := strings.Fields(line)
		if len(fields) < 8 {
			continue
		}
		n := ClusterNode{
			ID:        fields[0],
			Flags:     strings.Split(fields[2], ","),
			LinkState: fields[7],
		}
		if fields[3] != "-" {
			n.MasterID = fields[3]
		}
		addr := fields[1]
		if _, after, ok := strings.Cut(addr, ","); ok {
			n.PodName = PodNameFromFQDN(after)
		} else if before, _, ok := strings.Cut(addr, "@"); ok {
			n.PodName = PodNameFromFQDN(before)
		}
		for _, tok := range fields[8:] {
			if strings.HasPrefix(tok, "[") {
				continue
			}
			n.Slots = append(n.Slots, tok)
		}
		out = append(out, n)
	}
	return out
}

// PodNameFromFQDN extracts the leading pod label from an FQDN or host:port
// string (e.g. "demo-3.demo-headless.demo.svc.cluster.local" -> "demo-3").
func PodNameFromFQDN(s string) string {
	if i := strings.Index(s, ":"); i >= 0 {
		s = s[:i]
	}
	if i := strings.Index(s, "."); i >= 0 {
		s = s[:i]
	}
	return s
}

// SlotsCount sums slot tokens like "5461" and "12000-12100" into a total count.
func SlotsCount(tokens []string) int32 {
	var total int32
	for _, t := range tokens {
		if i := strings.Index(t, "-"); i > 0 {
			lo, err1 := strconv.Atoi(t[:i])
			hi, err2 := strconv.Atoi(t[i+1:])
			if err1 == nil && err2 == nil && hi >= lo {
				total += int32(hi - lo + 1)
			}
			continue
		}
		if _, err := strconv.Atoi(t); err == nil {
			total++
		}
	}
	return total
}

// SentinelView is what one Sentinel reports about the monitored master.
type SentinelView struct {
	Ordinal        int32
	Master         string // ip:port
	Flags          string
	OtherSentinels int
	StaleReplicas  int // s_down replica entries known by IP or scaled down
}

// ParseSentinelMaster decodes a SENTINEL MASTER or SENTINEL REPLICAS entry:
// a flat field/value array over RESP2, or a map over RESP3.
func ParseSentinelMaster(res any) (map[string]string, error) {
	out := map[string]string{}
	switch v := res.(type) {
	case []any:
		for i := 0; i+1 < len(v); i += 2 {
			out[fmt.Sprint(v[i])] = fmt.Sprint(v[i+1])
		}
	case map[any]any:
		for k, val := range v {
			out[fmt.Sprint(k)] = fmt.Sprint(val)
		}
	default:
		return nil, fmt.Errorf("unexpected SENTINEL MASTER reply type %T", res)
	}
	return out, nil
}
