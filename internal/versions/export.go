package versions

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"strings"

	"tagweir/internal/ledger"
	"tagweir/internal/projection"
)

type cursor struct {
	Collection string            `json:"c"`
	Window     projection.Window `json:"w"`
	Epoch      *int64            `json:"e"`
}

func (s *Server) encode(c cursor) (string, error) {
	payload, err := json.Marshal(c)
	if err != nil {
		return "", err
	}
	return s.seal("history", payload), nil
}

func (s *Server) seal(purpose string, payload []byte) string {
	digest := hmac.New(sha256.New, s.settings.CursorKey)
	_, _ = digest.Write([]byte(purpose + "\x00"))
	_, _ = digest.Write(payload)
	format := base64.RawURLEncoding
	return format.EncodeToString(payload) + "." + format.EncodeToString(digest.Sum(nil))
}

func (s *Server) unseal(purpose, stringCursor string) ([]byte, error) {
	bad := ledger.Fail(ledger.Invalid, "invalid continuation cursor")
	if len(stringCursor) > 2048 {
		return nil, bad
	}
	data, signature, ok := strings.Cut(stringCursor, ".")
	if !ok {
		return nil, bad
	}
	format := base64.RawURLEncoding
	payload, err := format.DecodeString(data)
	if err != nil {
		return nil, bad
	}
	claimed, err := format.DecodeString(signature)
	if err != nil {
		return nil, bad
	}
	digest := hmac.New(sha256.New, s.settings.CursorKey)
	_, _ = digest.Write([]byte(purpose + "\x00"))
	_, _ = digest.Write(payload)
	if !hmac.Equal(claimed, digest.Sum(nil)) {
		return nil, bad
	}
	return payload, nil
}

func (s *Server) decode(collection, stringCursor string) (cursor, error) {
	payload, err := s.unseal("history", stringCursor)
	if err != nil {
		return cursor{}, err
	}
	var c cursor
	if err := json.Unmarshal(payload, &c); err != nil || c.Collection != collection || c.Window.Through == nil || c.Epoch == nil {
		return cursor{}, ledger.Fail(ledger.Invalid, "invalid history cursor for this collection")
	}
	return c, nil
}

func baseWindow(r *http.Request) (projection.Window, error) {
	var out projection.Window
	var err error
	out.Limit, err = limit(r, 100, ledger.MaxPage)
	if err != nil {
		return out, err
	}
	out.After, err = number(r, "after", 0)
	if err != nil {
		return out, err
	}
	out.Through, err = optional(r, "through")
	if err != nil {
		return out, err
	}
	out.Version, err = number(r, "version", 0)
	if err != nil {
		return out, err
	}
	out.Artifact, err = queryID(r, "artifact")
	if err != nil {
		return out, err
	}
	out.Label, err = queryID(r, "label")
	return out, err
}

func (s *Server) window(r *http.Request) (cursor, error) {
	values := r.URL.Query()
	list, has := values["cursor"]
	if has {
		if len(values) != 1 || len(list) != 1 {
			return cursor{}, ledger.Fail(ledger.Invalid, "a history cursor cannot be combined with other filters")
		}
		return s.decode(collection(r), list[0])
	}
	window, err := baseWindow(r)
	return cursor{Collection: collection(r), Window: window}, err
}

type listed struct {
	projection.History
	Cursor string `json:"cursor,omitempty"`
}

func (s *Server) history(w http.ResponseWriter, r *http.Request) error {
	query, err := s.window(r)
	if err != nil {
		return err
	}
	result, err := s.views.History(r.Context(), query.Collection, query.Window, query.Epoch)
	if err != nil {
		return err
	}
	out := listed{History: result}
	if result.More {
		query.Window.After = result.Next
		query.Window.Through = &result.Through
		query.Epoch = &result.Epoch
		out.Cursor, err = s.encode(query)
		if err != nil {
			return err
		}
	}
	return writeJSON(w, http.StatusOK, out)
}

type exportLine struct {
	Type     string           `json:"type"`
	View     *projection.View `json:"view,omitempty"`
	Revision *ledger.Revision `json:"revision,omitempty"`
	Count    *int64           `json:"count,omitempty"`
}

func (s *Server) export(w http.ResponseWriter, r *http.Request) error {
	query, err := s.window(r)
	if err != nil {
		return err
	}
	page, err := s.views.History(r.Context(), query.Collection, query.Window, query.Epoch)
	if err != nil {
		return err
	}
	w.Header().Set("Content-Type", "application/x-ndjson")
	w.WriteHeader(http.StatusOK)
	writer := json.NewEncoder(w)
	if err := writer.Encode(exportLine{Type: "start", View: &page.View}); err != nil {
		return responseError{err}
	}
	query.Window.Through = &page.Through
	query.Epoch = &page.Epoch
	total := int64(0)
	for {
		for i := range page.Rows {
			select {
			case <-r.Context().Done():
				return responseError{r.Context().Err()}
			default:
			}
			if err := writer.Encode(exportLine{Type: "revision", Revision: &page.Rows[i]}); err != nil {
				return responseError{err}
			}
			total++
		}
		if !page.More {
			break
		}
		if err := http.NewResponseController(w).Flush(); err != nil {
			return responseError{err}
		}
		query.Window.After = page.Next
		next, err := s.views.History(r.Context(), query.Collection, query.Window, query.Epoch)
		if err != nil {
			_ = writer.Encode(exportLine{Type: "interrupted"})
			return responseError{err}
		}
		page = next
	}
	if err := writer.Encode(exportLine{Type: "complete", Count: &total}); err != nil {
		return responseError{err}
	}
	return nil
}
