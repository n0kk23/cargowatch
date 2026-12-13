package detection

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"cargowatch/internal/event/flow"
)

func TestLoadHubbleRule(t *testing.T) {
	file := filepath.Join(t.TempDir(), "rules.yaml")
	rule := `rules:
  - id: production-drop
    source: hubble
    condition: verdict == "DROPPED" && destinationNamespace == "production" && destinationPort == -1
`
	if err := os.WriteFile(file, []byte(rule), 0o600); err != nil {
		t.Fatal(err)
	}
	engine, err := LoadRules(file)
	if err != nil {
		t.Fatal(err)
	}
	record := flow.Event{Observation: flow.Observation{
		ID:          "flow",
		Verdict:     flow.Dropped,
		Destination: flow.Endpoint{Namespace: "production"},
	}}
	matches, err := engine.MatchFlow(record)
	if err != nil || len(matches) != 1 || matches[0].RuleID != "production-drop" || matches[0].EventKey != record.CursorKey() {
		t.Fatalf("matches = %+v, error = %v", matches, err)
	}
	record.Verdict = flow.Forwarded
	if matches, err := engine.MatchFlow(record); err != nil || len(matches) != 0 {
		t.Fatalf("forwarded flow matches = %+v, error = %v", matches, err)
	}

	for name, input := range map[string]string{
		"unknown field": rule + "    typo: true\n",
		"duplicate ID":  rule + "  - id: production-drop\n    source: hubble\n    condition: 'true'\n",
		"reserved ID":   strings.Replace(rule, "production-drop", PodExecProcessRule, 1),
		"not boolean":   "rules: [{id: bad, source: hubble, condition: destinationPort}]",
		"second doc":    rule + "---\nrules: []\n",
	} {
		t.Run(name, func(t *testing.T) {
			if err := os.WriteFile(file, []byte(input), 0o600); err != nil {
				t.Fatal(err)
			}
			if _, err := LoadRules(file); err == nil {
				t.Fatal("invalid rule file accepted")
			}
		})
	}
}
