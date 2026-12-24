//go:build chaos

package chaos

import (
	"flag"
	"fmt"
	"path/filepath"
	"testing"
)

var (
	seedsFlag    = flag.String("chaos.seeds", "1", "seeds to run: N, A-B or a comma list")
	scenarioFlag = flag.String("chaos.scenario", "", "scenario to run (default: all)")
)

// TestChaos runs every selected scenario with every selected seed, one
// run at a time, appending each run's result to out/summary.txt as soon as
// it is done (make chaos totals the file).
func TestChaos(t *testing.T) {
	seeds, err := ParseSeeds(*seedsFlag)
	if err != nil {
		t.Fatalf("-chaos.seeds: %v", err)
	}
	scenarios, err := SelectScenarios(*scenarioFlag)
	if err != nil {
		t.Fatalf("-chaos.scenario: %v", err)
	}

	summary := NewSummary(filepath.Join(OutRoot, "summary.txt"))
	defer func() {
		if err := summary.Err(); err != nil {
			t.Errorf("append to the summary: %v", err)
		}
		t.Logf("\n%s", summary.String())
	}()
	for _, scenario := range scenarios {
		t.Run(scenario, func(t *testing.T) {
			for _, seed := range seeds {
				t.Run(fmt.Sprintf("seed=%d", seed), func(t *testing.T) {
					added := summary.Len()
					defer func() {
						// A run that failed before its checks adds no result.
						if t.Failed() && summary.Len() == added {
							summary.Add(Result{Scenario: scenario, Seed: seed, Failures: []string{"run aborted before its checks (see the test log)"}})
						}
					}()
					RunInto(t, scenario, seed, summary)
				})
			}
		})
	}
}
