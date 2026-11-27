package ring

import (
	"fmt"
	"testing"
)

func TestBalancedAndMinimalMovement(t *testing.T) {
	a, b, c := "localhost:7012", "localhost:7013", "localhost:7014"
	three := New([]string{a, b, c})
	two := New([]string{a, b})

	const keys = 30000
	counts := map[string]int{}
	moved := 0
	for i := range keys {
		k := fmt.Sprintf("device-%d", i)
		before, after := three.Get(k), two.Get(k)
		counts[before]++
		if before != c && before != after {
			moved++
		}
	}

	for backend, n := range counts {
		if n < keys/3*8/10 || n > keys/3*12/10 {
			t.Errorf("backend %s owns %d of %d keys, want within 20%% of even", backend, n, keys)
		}
	}
	if moved != 0 {
		t.Errorf("removing c moved %d keys that c did not own", moved)
	}
	if New(nil).Get("x") != "" {
		t.Error("empty ring should return no backend")
	}
}
