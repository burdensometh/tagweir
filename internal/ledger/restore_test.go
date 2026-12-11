package ledger

import (
	"fmt"
	"testing"
	"time"
)

func timeNow() time.Time { return time.Unix(1_700_000_000, 0).UTC() }

func TestRestoreValidation(t *testing.T) {
	good := Restore{
		Key: "fix-qa", Author: "operator", Artifact: "loom-1",
		Label: "qa", BasisSeq: 7, ExpectedHead: 5,
	}
	if err := good.Validate(); err != nil {
		t.Fatalf("valid restore rejected: %v", err)
	}
	cases := map[string]Restore{
		"bad key":        {Key: "bad key", Author: "a", Artifact: "a", Label: "a", BasisSeq: 1},
		"bad author":     {Key: "k", Author: "a/b", Artifact: "a", Label: "a", BasisSeq: 1},
		"bad artifact":   {Key: "k", Author: "a", Artifact: "A", Label: "a", BasisSeq: 1},
		"bad label":      {Key: "k", Author: "a", Artifact: "a", Label: "", BasisSeq: 1},
		"zero basis":     {Key: "k", Author: "a", Artifact: "a", Label: "a", BasisSeq: 0},
		"negative basis": {Key: "k", Author: "a", Artifact: "a", Label: "a", BasisSeq: -2},
		"negative head":  {Key: "k", Author: "a", Artifact: "a", Label: "a", BasisSeq: 1, ExpectedHead: -1},
	}
	for name, command := range cases {
		t.Run(name, func(t *testing.T) {
			if err := command.Validate(); !IsCode(err, Invalid) {
				t.Fatalf("expected invalid_input, got %v", err)
			}
		})
	}
}

func TestRestoreFingerprintCoversGuard(t *testing.T) {
	base := Restore{
		Key: "fix-qa", Author: "operator", Artifact: "loom-1",
		Label: "qa", BasisSeq: 7, ExpectedHead: 5,
	}
	original, err := base.Fingerprint()
	if err != nil {
		t.Fatal(err)
	}
	moved := base
	moved.ExpectedHead = 9
	other, err := moved.Fingerprint()
	if err != nil {
		t.Fatal(err)
	}
	if original == other {
		t.Fatal("fingerprint must distinguish different expected heads")
	}
	reBasis := base
	reBasis.BasisSeq = 3
	other, err = reBasis.Fingerprint()
	if err != nil {
		t.Fatal(err)
	}
	if original == other {
		t.Fatal("fingerprint must distinguish different basis revisions")
	}
	again, err := base.Fingerprint()
	if err != nil || again != original {
		t.Fatal("fingerprint is not deterministic")
	}
}

func TestRestoreRevisionCarriesBasis(t *testing.T) {
	basis := int64(4)
	r := Revision{
		Collection: "handoff", Seq: 9, Artifact: "loom-1", Label: "qa", Version: 1,
		Value: "", Deleted: true, Author: "operator", Category: CategoryRestore,
		Previous: 3, Basis: &basis,
	}
	values := r.RestoreValues()
	if len(values) != 12 {
		t.Fatalf("restore insert needs 12 columns, got %d", len(values))
	}
	if values[10] != &basis {
		t.Fatalf("basis must be bound at column position 10, got %v", values[10])
	}
	if r.Category != CategoryRestore || !r.Deleted {
		t.Fatal("restore revision must keep its category and tombstone flag")
	}
}

func TestScanRestoreRevisionRoundTrip(t *testing.T) {
	basis := int64(4)
	recorded := timeNow()
	row := []any{
		"handoff", int64(9), "loom-1", "qa", int64(1), "", true, "operator",
		CategoryRestore, int64(3), &basis, recorded,
	}
	got, err := ScanRestoreRevision(restoreScanner{row: row})
	if err != nil {
		t.Fatal(err)
	}
	if got.Basis == nil || *got.Basis != 4 || got.Category != CategoryRestore || !got.Deleted {
		t.Fatalf("scanned restore revision lost fields: %+v", got)
	}

	noBasis := append([]any{}, row...)
	noBasis[10] = nil
	got, err = ScanRestoreRevision(restoreScanner{row: noBasis})
	if err != nil {
		t.Fatal(err)
	}
	if got.Basis != nil {
		t.Fatalf("nil basis must scan as nil, got %v", *got.Basis)
	}
}

// restoreScanner hands each scan target the prebuilt row value, including
// time.Time for recorded_at, without depending on a live database.
type restoreScanner struct {
	row []any
}

func (s restoreScanner) Scan(targets ...any) error {
	for i, target := range targets {
		switch out := target.(type) {
		case *string:
			*out = s.row[i].(string)
		case *int64:
			*out = s.row[i].(int64)
		case *bool:
			*out = s.row[i].(bool)
		case **int64:
			if s.row[i] == nil {
				*out = nil
			} else {
				v := s.row[i].(*int64)
				*out = v
			}
		case *time.Time:
			*out = s.row[i].(time.Time)
		default:
			return fmt.Errorf("unsupported scan target at %d", i)
		}
	}
	return nil
}
