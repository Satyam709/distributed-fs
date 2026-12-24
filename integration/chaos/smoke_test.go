//go:build integration

package chaos

import "testing"

// TestChaosSmoke runs seed 1 of the mixed scenario, so the integration
// gate exercises the whole harness.
func TestChaosSmoke(t *testing.T) {
	res := Run(t, "mixed", 1)
	t.Logf("chaos smoke: %s", res.Line())
}
