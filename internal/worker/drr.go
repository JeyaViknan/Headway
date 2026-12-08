package worker

// drr hands out dispatch slots across tenants by deficit round robin. Every dispatch costs
// one unit and a tenant's quantum is its weight, so tenants with work get slots in
// proportion to their weights, and a tenant with nothing sendable is skipped at once
// (and loses its leftover credit, so it cannot save up a burst).
//
// A tenant with a million queued events gets no more than its share: when a slot frees up,
// every other tenant with work is at most one round away.
type drr struct {
	order   []string
	weight  map[string]int
	deficit map[string]int
	cursor  int
}

func newDRR() *drr {
	return &drr{weight: map[string]int{}, deficit: map[string]int{}}
}

// set adds a tenant or updates its weight.
func (d *drr) set(tenant string, weight int) {
	if weight < 1 {
		weight = 1
	}
	if _, ok := d.weight[tenant]; !ok {
		d.order = append(d.order, tenant)
	}
	d.weight[tenant] = weight
}

func (d *drr) remove(tenant string) {
	for i, t := range d.order {
		if t != tenant {
			continue
		}
		d.order = append(d.order[:i], d.order[i+1:]...)
		if i < d.cursor {
			d.cursor--
		}
		if d.cursor >= len(d.order) {
			d.cursor = 0
		}
		delete(d.weight, tenant)
		delete(d.deficit, tenant)
		return
	}
}

func (d *drr) advance() {
	d.cursor++
	if d.cursor >= len(d.order) {
		d.cursor = 0
	}
}

// next returns the tenant that gets the next slot, among those for which eligible is true.
func (d *drr) next(eligible func(tenant string) bool) (string, bool) {
	for range len(d.order) {
		t := d.order[d.cursor]
		if !eligible(t) {
			d.deficit[t] = 0
			d.advance()
			continue
		}
		if d.deficit[t] <= 0 {
			d.deficit[t] += d.weight[t] // a new visit: grant the quantum
		}
		d.deficit[t]--
		if d.deficit[t] <= 0 {
			d.advance()
		}
		return t, true
	}
	return "", false
}
