package ledger

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"time"
	"unicode/utf8"
)

type Code string

const (
	Invalid     Code = "invalid_input"
	Missing     Code = "not_found"
	Conflict    Code = "conflict"
	Stale       Code = "stale_revision"
	Behind      Code = "behind"
	Forbidden   Code = "forbidden"
	Unavailable Code = "unavailable"
)

type Fault struct {
	Code Code
	Text string
}

func (f *Fault) Error() string {
	return f.Text
}

func Fail(code Code, format string, args ...any) error {
	return &Fault{Code: code, Text: fmt.Sprintf(format, args...)}
}

func IsCode(err error, code Code) bool {
	var fault *Fault
	return errors.As(err, &fault) && fault.Code == code
}

const MaxBatch = 100
const MaxPage = 500

// RestoreColumns reads a revision including its restore basis. The restore
// insert deliberately omits recorded_at so the column default applies, hence
// the separate insert column list.
const (
	HistoryColumns = "collection, seq, artifact, label, version, value, deleted, author, category, previous, recorded_at"
	RestoreColumns = "collection, seq, artifact, label, version, value, deleted, author, category, previous, basis, recorded_at"
	restoreInsert  = "collection, seq, artifact, label, version, value, deleted, author, category, previous, basis"
)

const (
	CategoryCurrent    = "current"
	CategoryHistorical = "historical"
	CategoryRestore    = "restore"
)

var identity = regexp.MustCompile("^[a-z0-9][a-z0-9._-]{0,62}$")

func ValidateID(field, input string) error {
	if !identity.MatchString(input) {
		return Fail(Invalid, "%s must be 1 to 63 lowercase identifier characters", field)
	}
	return nil
}

func ValidateText(field, input string, max int, allowEmpty bool) error {
	if !utf8.ValidString(input) || strings.ContainsRune(input, 0) || len(input) > max {
		return Fail(Invalid, "%s must be UTF-8 without NUL and at most %d bytes", field, max)
	}
	if !allowEmpty && strings.TrimSpace(input) == "" {
		return Fail(Invalid, "%s is required", field)
	}
	return nil
}

type Collection struct {
	ID          string    `json:"id"`
	Title       string    `json:"title"`
	CreatedAt   time.Time `json:"created_at"`
	Tail        int64     `json:"tail"`
	Source      string    `json:"source"`
	Epoch       int64     `json:"epoch"`
	MirrorAfter *int64    `json:"mirror_after"`
}

type Artifact struct {
	Collection  string    `json:"collection"`
	ID          string    `json:"id"`
	Description string    `json:"description"`
	CreatedAt   time.Time `json:"created_at"`
}

type Change struct {
	Artifact string `json:"artifact"`
	Label    string `json:"label"`
	Version  int64  `json:"version"`
	Value    string `json:"value"`
	Delete   bool   `json:"delete"`
	Expect   *int64 `json:"expect_revision,omitempty"`
}

type Write struct {
	Key     string   `json:"key"`
	Author  string   `json:"author"`
	Changes []Change `json:"changes"`
}

func (w Write) Validate() error {
	if err := ValidateID("key", w.Key); err != nil {
		return err
	}
	if err := ValidateID("author", w.Author); err != nil {
		return err
	}
	if len(w.Changes) == 0 || len(w.Changes) > MaxBatch {
		return Fail(Invalid, "changes must hold between 1 and %d revisions", MaxBatch)
	}
	for _, change := range w.Changes {
		if err := change.Validate(); err != nil {
			return err
		}
	}
	return nil
}

func (c Change) Validate() error {
	if err := ValidateID("artifact", c.Artifact); err != nil {
		return err
	}
	if err := ValidateID("label", c.Label); err != nil {
		return err
	}
	if c.Version < 1 {
		return Fail(Invalid, "version must be positive")
	}
	if c.Expect != nil && *c.Expect < 0 {
		return Fail(Invalid, "expect_revision cannot be negative")
	}
	if c.Delete && c.Value != "" {
		return Fail(Invalid, "a tombstone cannot have a value")
	}
	return ValidateText("value", c.Value, 4096, true)
}

func (w Write) Fingerprint() (string, error) {
	encoded, err := json.Marshal(w)
	if err != nil {
		return "", err
	}
	hash := sha256.Sum256(encoded)
	return hex.EncodeToString(hash[:]), nil
}

type Revision struct {
	Collection string    `json:"collection"`
	Seq        int64     `json:"seq"`
	Artifact   string    `json:"artifact"`
	Label      string    `json:"label"`
	Version    int64     `json:"version"`
	Value      string    `json:"value"`
	Deleted    bool      `json:"deleted"`
	Author     string    `json:"author"`
	Category   string    `json:"category"`
	Previous   int64     `json:"previous"`
	Basis      *int64    `json:"basis,omitempty"`
	RecordedAt time.Time `json:"recorded_at"`
}

func (r Revision) Values() []any {
	return []any{
		r.Collection, r.Seq, r.Artifact, r.Label, r.Version, r.Value,
		r.Deleted, r.Author, r.Category, r.Previous, r.RecordedAt,
	}
}

// RestoreInsertValues binds the columns in restoreInsert: recorded_at is
// supplied by the database default, not by the caller.
func (r Revision) RestoreInsertValues() []any {
	return []any{
		r.Collection, r.Seq, r.Artifact, r.Label, r.Version, r.Value,
		r.Deleted, r.Author, r.Category, r.Previous, r.Basis,
	}
}

func (r Revision) RestoreValues() []any {
	return []any{
		r.Collection, r.Seq, r.Artifact, r.Label, r.Version, r.Value,
		r.Deleted, r.Author, r.Category, r.Previous, r.Basis, r.RecordedAt,
	}
}

type Scanner interface {
	Scan(...any) error
}

func ScanRevision(s Scanner) (Revision, error) {
	var r Revision
	err := s.Scan(
		&r.Collection, &r.Seq, &r.Artifact, &r.Label, &r.Version, &r.Value,
		&r.Deleted, &r.Author, &r.Category, &r.Previous, &r.RecordedAt,
	)
	return r, err
}

func ScanRestoreRevision(s Scanner) (Revision, error) {
	var r Revision
	err := s.Scan(
		&r.Collection, &r.Seq, &r.Artifact, &r.Label, &r.Version, &r.Value,
		&r.Deleted, &r.Author, &r.Category, &r.Previous, &r.Basis, &r.RecordedAt,
	)
	return r, err
}

type WriteReceipt struct {
	Key       string     `json:"key"`
	Revisions []Revision `json:"revisions"`
	Reused    bool       `json:"reused"`
}

// Restore is an operator command that re-establishes a label's current value
// from a specific historical revision (or deletes the label by restoring a
// historical tombstone). ExpectedHead guards against overwriting a newer
// write: it holds the current label head observed when the command was built.
type Restore struct {
	Key          string `json:"key"`
	Author       string `json:"author"`
	Artifact     string `json:"artifact"`
	Label        string `json:"label"`
	BasisSeq     int64  `json:"basis_revision"`
	ExpectedHead int64  `json:"expected_head"`
}

func (c Restore) Validate() error {
	if err := ValidateID("key", c.Key); err != nil {
		return err
	}
	if err := ValidateID("author", c.Author); err != nil {
		return err
	}
	if err := ValidateID("artifact", c.Artifact); err != nil {
		return err
	}
	if err := ValidateID("label", c.Label); err != nil {
		return err
	}
	if c.BasisSeq < 1 {
		return Fail(Invalid, "basis_revision must reference a positive revision sequence")
	}
	if c.ExpectedHead < 0 {
		return Fail(Invalid, "expected_head cannot be negative")
	}
	return nil
}

func (c Restore) Fingerprint() (string, error) {
	encoded, err := json.Marshal(c)
	if err != nil {
		return "", err
	}
	hash := sha256.Sum256(encoded)
	return hex.EncodeToString(hash[:]), nil
}

// RestoreReceipt is the committed response. Basis describes the historical
// revision the new head was copied from, so every restore result points at
// its evidence.
type RestoreReceipt struct {
	Key      string   `json:"key"`
	Revision Revision `json:"revision"`
	Basis    Revision `json:"basis"`
	Reused   bool     `json:"reused"`
}

type ScanFilter struct {
	After    int64
	Through  int64
	Limit    int
	Artifact string
	Label    string
	Version  int64
}

func (f ScanFilter) Validate() error {
	if f.Limit < 1 || f.Limit > MaxPage {
		return Fail(Invalid, "limit must be between 1 and %d", MaxPage)
	}
	if f.After < 0 || f.Through < f.After || f.Version < 0 {
		return Fail(Invalid, "invalid sequence window or version")
	}
	if f.Artifact != "" {
		if err := ValidateID("artifact", f.Artifact); err != nil {
			return err
		}
	}
	if f.Label != "" {
		return ValidateID("label", f.Label)
	}
	return nil
}

type Delivery struct {
	Published   int64      `json:"published"`
	Received    int64      `json:"received"`
	PublishedAt *time.Time `json:"published_at"`
	ReceivedAt  *time.Time `json:"received_at"`
}

type RouteChange struct {
	Collection string    `json:"collection"`
	Epoch      int64     `json:"epoch"`
	Source     string    `json:"source"`
	Request    string    `json:"request"`
	Actor      string    `json:"actor"`
	Through    int64     `json:"through"`
	ChangedAt  time.Time `json:"changed_at"`
}
