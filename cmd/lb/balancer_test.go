package main

import (
	"fmt"
	"testing"
)

func TestHealthChangeMovesOnlyAffectedStreams(t *testing.T) {
	b := newBalancer([]string{"g1", "g2", "g3"}, nil)
	if b.open("d", func() {}) != nil {
		t.Fatal("no backend is healthy yet, open should fail")
	}
	b.setHealth("g1", true)
	b.setHealth("g2", true)

	cancelled := map[string]bool{}
	owner := map[string]string{}
	for i := range 300 {
		id := fmt.Sprintf("device-%d", i)
		s := b.open(id, func() { cancelled[id] = true })
		owner[id] = s.backend
	}

	b.setHealth("g3", true)
	moved := 0
	for id, was := range owner {
		now := b.pick(id)
		if cancelled[id] != (now != was) {
			t.Fatalf("%s: owner %s -> %s, cancelled=%v", id, was, now, cancelled[id])
		}
		if cancelled[id] {
			moved++
			if now != "g3" {
				t.Fatalf("%s moved to %s, only g3 joined", id, now)
			}
		}
	}
	if moved == 0 || moved == len(owner) {
		t.Fatalf("expected some but not all streams to move, got %d", moved)
	}
}
