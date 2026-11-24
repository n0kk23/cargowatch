package audit

import (
	"encoding/json"
	"testing"
)

func TestOutcomeJSON(t *testing.T) {
	var decoded Outcome
	if err := json.Unmarshal([]byte(`"accepted"`), &decoded); err != nil || decoded != OutcomeAccepted {
		t.Fatalf("decoded outcome = %v, error = %v", decoded, err)
	}

	encoded, err := json.Marshal(decoded)
	if err != nil || string(encoded) != `"accepted"` {
		t.Fatalf("encoded outcome = %s, error = %v", encoded, err)
	}

	if err := json.Unmarshal([]byte(`1`), &decoded); err == nil {
		t.Error("decoded a number as an outcome")
	}
}
