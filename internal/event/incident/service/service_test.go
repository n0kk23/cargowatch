package service

import (
	"errors"
	"testing"

	"cargowatch/internal/event/alert"
	"cargowatch/internal/event/incident"
)

func TestIncidentChanges(t *testing.T) {
	const limit = 2 // linked alerts per incident
	original := incident.Record{
		Summary: incident.Summary{Status: incident.Investigating, AlertCount: 1},
		History: []incident.Change{{Edit: incident.Edit{Add: []alert.ID{"first"}}}},
	}
	for name, edit := range map[string]incident.Edit{
		"duplicate":                   {Add: []alert.ID{"first"}},
		"repeat in edit":              {Add: []alert.ID{"second", "second"}},
		"over limit":                  {Add: []alert.ID{"second", "third"}},
		"unknown":                     {Remove: []alert.ID{"other"}},
		"ambiguous":                   {Add: []alert.ID{"second"}, Remove: []alert.ID{"second"}},
		"resolve without explanation": {Status: incident.Resolved, Resolution: "  "},
		"premature resolution":        {Resolution: "complete"},
		"empty comment":               {Note: "  "},
		"invalid assignee":            {Assignee: new("operator")},
		"reset":                       {Status: incident.Open},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := apply(original, &edit, limit)
			if _, ok := errors.AsType[*incident.ValidationError](err); !ok {
				t.Fatalf("invalid edit returned %v", err)
			}
		})
	}
	detach := incident.Edit{Remove: []alert.ID{"first"}}
	if updated, err := apply(original, &detach, limit); err != nil || updated.AlertCount != 0 {
		t.Fatalf("detach last alert: %+v, %v", updated, err)
	}
	replace := incident.Edit{Add: []alert.ID{"second"}, Remove: []alert.ID{"first"}}
	if updated, err := apply(original, &replace, limit); err != nil || updated.AlertCount != 1 {
		t.Fatalf("replace: %+v, %v", updated, err)
	}
	closeEdit := incident.Edit{Status: incident.Resolved, Resolution: " confirmed "}
	closed, err := apply(original, &closeEdit, limit)
	if err != nil || closed.Status != incident.Resolved || closeEdit.Resolution != "confirmed" {
		t.Fatalf("close: %+v, %v", closed, err)
	}
	original.Summary = closed
	reopen := incident.Edit{Status: incident.Investigating}
	_, err = apply(original, &reopen, limit)
	if _, ok := errors.AsType[*incident.ValidationError](err); !ok {
		t.Fatalf("reopen without reason: %v", err)
	}
	reopen.Note = "new evidence"
	if updated, err := apply(original, &reopen, limit); err != nil || updated.Status != incident.Investigating {
		t.Fatalf("reopen: %+v, %v", updated, err)
	}
}
