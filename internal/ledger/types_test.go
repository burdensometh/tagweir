package ledger

import (
	"strings"
	"testing"
)

func TestInvalidWrites(t *testing.T) {
	zero := int64(0)
	ok := Change{Artifact: "loom-1", Label: "qc", Version: 1, Value: "passed", Expect: &zero}
	for _, tc := range []struct {
		name   string
		change Change
	}{
		{"negative version", Change{Artifact: ok.Artifact, Label: ok.Label, Version: -1}},
		{"delete with value", Change{Artifact: ok.Artifact, Label: ok.Label, Version: 1, Value: "bad", Delete: true}},
		{"path", Change{Artifact: "a/b", Label: ok.Label, Version: 1}},
		{"oversized", Change{Artifact: ok.Artifact, Label: ok.Label, Version: 1, Value: strings.Repeat("x", 4097)}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := tc.change.Validate(); !IsCode(err, Invalid) {
				t.Fatalf("unexpected validation result: %v", err)
			}
		})
	}
	if err := ok.Validate(); err != nil {
		t.Fatal(err)
	}
}

func TestFingerprintIncludesExplicitExpectation(t *testing.T) {
	zero := int64(0)
	with := Write{Key: "key", Author: "ops", Changes: []Change{{Artifact: "fixture", Label: "qa", Version: 1, Expect: &zero}}}
	before, err := with.Fingerprint()
	if err != nil {
		t.Fatal(err)
	}
	with.Changes[0].Expect = nil
	after, err := with.Fingerprint()
	if err != nil {
		t.Fatal(err)
	}
	if before == after {
		t.Fatal("absent and explicit zero expectations have different effects")
	}
}
