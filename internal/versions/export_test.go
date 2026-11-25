package versions

import (
	"testing"

	"tagweir/internal/projection"
)

func TestHistoryCursorScopes(t *testing.T) {
	s := Server{settings: Settings{CursorKey: []byte("test-key-used-only-for-test")}}
	through, epoch := int64(15), int64(2)
	w := projection.Window{After: 4, Through: &through, Limit: 10, Artifact: "stamp", Label: "qa", Version: 3}
	text, err := s.encode(cursor{Collection: "fixture", Window: w, Epoch: &epoch})
	if err != nil {
		t.Fatal(err)
	}
	out, err := s.decode("fixture", text)
	if err != nil || *out.Epoch != epoch || *out.Window.Through != through || out.Window.After != 4 {
		t.Fatalf("unexpected cursor: %+v (%v)", out, err)
	}
	if _, err := s.decode("neighbor", text); err == nil {
		t.Fatal("cursor escaped its scope")
	}
	if _, err := s.unseal("catalog", text); err == nil {
		t.Fatal("history cursor accepted by catalog")
	}
	if _, err := s.decode("fixture", "a"+text); err == nil {
		t.Fatal("tampered cursor accepted")
	}
}
