package versions

import (
	"encoding/json"
	"net/http"
	"strconv"

	"tagweir/internal/ledger"
	"tagweir/internal/projection"
)

type catalogCursor struct {
	Collection string                   `json:"collection"`
	Artifact   string                   `json:"artifact"`
	Epoch      int64                    `json:"epoch"`
	Filter     projection.CatalogFilter `json:"filter"`
}

func (s *Server) parseCatalog(r *http.Request) (catalogCursor, error) {
	c := catalogCursor{Collection: collection(r), Artifact: r.PathValue("artifact")}
	vals := r.URL.Query()
	if cursor, ok := vals["cursor"]; ok {
		if len(cursor) != 1 || len(vals) != 1 {
			return c, ledger.Fail(ledger.Invalid, "a catalog cursor cannot be combined with other filters")
		}
		data, err := s.unseal("catalog", cursor[0])
		if err != nil {
			return c, err
		}
		var stored catalogCursor
		err = json.Unmarshal(data, &stored)
		if err != nil || c.Collection != stored.Collection || c.Artifact != stored.Artifact ||
			stored.Filter.Through == nil || stored.Epoch < 1 {
			return c, ledger.Fail(ledger.Invalid, "catalog cursor does not match this artifact")
		}
		return stored, nil
	}
	var err error
	c.Filter.Limit, err = limit(r, 50, ledger.MaxPage)
	if err != nil {
		return c, err
	}
	c.Filter.After, err = queryID(r, "after")
	if err != nil {
		return c, err
	}
	c.Filter.Prefix, err = queryID(r, "prefix")
	if err != nil {
		return c, err
	}
	c.Filter.Through, err = optional(r, "through")
	if err != nil {
		return c, err
	}
	if values, ok := vals["deleted"]; ok {
		if len(values) != 1 {
			return c, ledger.Fail(ledger.Invalid, "deleted may appear only once")
		}
		c.Filter.IncludeDeleted, err = strconv.ParseBool(values[0])
		if err != nil {
			return c, ledger.Fail(ledger.Invalid, "deleted must be a boolean")
		}
	}
	return c, nil
}

func (s *Server) catalog(w http.ResponseWriter, r *http.Request) error {
	c, err := s.parseCatalog(r)
	if err != nil {
		return err
	}
	var epoch *int64
	if c.Epoch != 0 {
		epoch = &c.Epoch
	}
	out, err := s.views.Catalog(r.Context(), c.Collection, c.Artifact, c.Filter, epoch)
	if err != nil {
		return err
	}
	envelope := struct {
		projection.Catalog
		Cursor string `json:"cursor,omitempty"`
	}{Catalog: out}
	if out.More {
		c.Epoch = out.Epoch
		c.Filter.Through = &out.Through
		c.Filter.After = out.After
		data, err := json.Marshal(c)
		if err != nil {
			return err
		}
		envelope.Cursor = s.seal("catalog", data)
	}
	return writeJSON(w, http.StatusOK, envelope)
}

func (s *Server) timeline(w http.ResponseWriter, r *http.Request) error {
	before, err := optional(r, "before")
	if err != nil {
		return err
	}
	through, err := optional(r, "through")
	if err != nil {
		return err
	}
	size, err := limit(r, 30, ledger.MaxPage)
	if err != nil {
		return err
	}
	out, err := s.views.Timeline(r.Context(), collection(r), projection.Point{
		Artifact: r.PathValue("artifact"), Label: r.PathValue("label"), Through: through,
	}, before, size)
	return reply(w, http.StatusOK, out, err)
}
