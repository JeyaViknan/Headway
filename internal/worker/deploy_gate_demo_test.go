package worker

import "testing"

// Lives only on the demo/failing-test branch: a red test must stop CI before the deploy job.
func TestDeployGateDemo(t *testing.T) {
	t.Fatal("deliberately failing test: the deploy job must not run for this commit")
}
