package main

import (
	"strconv"
	"testing"
	"time"
)

func TestPubBrokerColumn(t *testing.T) {
	now := strconv.FormatInt(time.Now().UnixMilli(), 10)
	old := strconv.FormatInt(time.Now().Add(-time.Hour).UnixMilli(), 10)
	instances := map[string]string{
		"up_primary": "h1", "up_primary_time": now, "up_primary_pub": now + "|node2:1884",
		"up_secondary": "h2", "up_secondary_time": now, "up_secondary_pub": now + "|node3:1884",
		"down_primary": "h1", "down_primary_time": now, "down_primary_pub": now + "|none",
		"stale_primary": "h1", "stale_primary_time": old, "stale_primary_pub": old + "|node1:1884",
		// Role taken over by an instance that doesn't write "_pub".
		"taken_primary": "h1", "taken_primary_time": now, "taken_primary_pub": old + "|node1:1884",
		"nodered_primary": "h1", "nodered_primary_time": now,
		// A leftover on its own must not make a centre appear.
		"gone_secondary_pub": old + "|node1:1884",
	}
	nodes := parseInstances(instances)
	want := map[string][2]string{
		"up": {"node2:1884", colGreen}, "down": {"none", colRed}, "stale": {"node1:1884", colDim},
		"taken": {"-", colDim}, "nodered": {"-", colDim},
	}
	if len(nodes) != len(want) {
		t.Errorf("got %d centres, want %d", len(nodes), len(want))
	}
	var order []string
	for id, w := range want {
		n := nodes[id]
		if n == nil {
			t.Fatalf("%s missing", id)
		}
		order = append(order, id)
		if d, c := pubCell(n.primaryPub, n.primaryTime, time.Minute, colGreen); d != w[0] || c != w[1] {
			t.Errorf("%s: got %q %q, want %q %q", id, d, c, w[0], w[1])
		}
	}
	n := nodes["up"]
	if d, c := pubCell(n.secondaryPub, n.secondaryTime, time.Minute, colCyan); d != "node3:1884" || c != colCyan {
		t.Errorf("secondary: got %q %q", d, c)
	}
	printTable(nodes, order, time.Minute, false)
}
