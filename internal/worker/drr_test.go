package worker

import (
	"math/rand/v2"
	"testing"
)

func TestDRRSharesByWeight(t *testing.T) {
	d := newDRR()
	d.set("a", 3)
	d.set("b", 1)
	count := map[string]int{}
	for range 4000 {
		ten, ok := d.next(func(string) bool { return true })
		if !ok {
			t.Fatal("no tenant")
		}
		count[ten]++
	}
	if count["a"] != 3000 || count["b"] != 1000 {
		t.Fatalf("counts %v; want 3000/1000", count)
	}
}

// The noisy-neighbour case: a tenant with a huge backlog cannot keep a tenant with a few
// events waiting for more than one round.
func TestDRRNewTenantServedWithinOneRound(t *testing.T) {
	d := newDRR()
	d.set("a", 1)
	d.set("b", 1)
	bHasWork := false
	for range 100 {
		d.next(func(t string) bool { return t == "a" || bHasWork })
	}
	bHasWork = true
	for i := range 3 {
		ten, _ := d.next(func(string) bool { return true })
		if ten == "b" {
			return
		}
		if i == 2 {
			t.Fatal("b not served within one round")
		}
	}
}

func TestDRRSkipsIneligibleAndForgetsCredit(t *testing.T) {
	d := newDRR()
	d.set("a", 5)
	d.set("b", 1)
	ten, _ := d.next(func(string) bool { return true }) // a uses 1 of 5
	if ten != "a" {
		t.Fatalf("first = %s", ten)
	}
	// a has nothing to send: b gets everything, and a's leftover credit is dropped.
	for range 10 {
		if ten, _ := d.next(func(t string) bool { return t == "b" }); ten != "b" {
			t.Fatalf("got %s", ten)
		}
	}
	if _, ok := d.next(func(string) bool { return false }); ok {
		t.Fatal("nothing eligible but a tenant was returned")
	}
}

// Property: with random weights and random eligibility, over many picks every tenant that
// was always eligible gets at least its weighted share of the picks made while it was.
func TestDRRPropertyNoStarvation(t *testing.T) {
	r := rand.New(rand.NewPCG(1, 2))
	for trial := range 200 {
		d := newDRR()
		n := 2 + r.IntN(6)
		weights := map[string]int{}
		total := 0
		for i := range n {
			name := string(rune('a' + i))
			weights[name] = 1 + r.IntN(10)
			total += weights[name]
			d.set(name, weights[name])
		}
		// Tenant "a" always has work; others flicker.
		count := map[string]int{}
		picks := 0
		for range 50 * total {
			ten, ok := d.next(func(t string) bool { return t == "a" || r.IntN(2) == 0 })
			if !ok {
				t.Fatal("a is always eligible")
			}
			count[ten]++
			picks++
		}
		share := float64(weights["a"]) / float64(total)
		if got := float64(count["a"]) / float64(picks); got+0.01 < share {
			t.Fatalf("trial %d: a got %.3f of picks, fair share is at least %.3f (weights %v)", trial, got, share, weights)
		}
	}
}

func TestDRRRemove(t *testing.T) {
	d := newDRR()
	d.set("a", 1)
	d.set("b", 1)
	d.set("c", 1)
	d.next(func(string) bool { return true }) // a
	d.remove("a")
	seen := map[string]bool{}
	for range 4 {
		ten, _ := d.next(func(string) bool { return true })
		seen[ten] = true
	}
	if seen["a"] || !seen["b"] || !seen["c"] {
		t.Fatalf("seen %v", seen)
	}
	d.remove("b")
	d.remove("c")
	if _, ok := d.next(func(string) bool { return true }); ok {
		t.Fatal("empty drr returned a tenant")
	}
}
