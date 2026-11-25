package versions

import (
	"net/http"

	"github.com/jackc/pgx/v5"
	"tagweir/internal/ledger"
	"tagweir/internal/projection"
)

func (s *Server) createCollection(w http.ResponseWriter, r *http.Request) error {
	var input struct {
		ID    string `json:"id"`
		Title string `json:"title"`
	}
	if err := readJSON(w, r, &input); err != nil {
		return err
	}
	out, err := s.db.CreateCollection(r.Context(), input.ID, input.Title)
	if err != nil {
		return err
	}
	return writeJSON(w, http.StatusCreated, out)
}

func (s *Server) listCollections(w http.ResponseWriter, r *http.Request) error {
	after, err := queryID(r, "after")
	if err != nil {
		return err
	}
	size, err := limit(r, 50, ledger.MaxPage)
	if err != nil {
		return err
	}
	out, err := s.db.Collections(r.Context(), after, size)
	if err != nil {
		return err
	}
	return writeJSON(w, http.StatusOK, out)
}

type status struct {
	ledger.Collection
	Delivery ledger.Delivery `json:"delivery"`
}

func (s *Server) collectionStatus(w http.ResponseWriter, r *http.Request) error {
	ctx := r.Context()
	id := collection(r)
	var out status
	err := s.db.View(ctx, func(tx pgx.Tx) error {
		c, err := ledger.FindCollection(ctx, tx, id)
		if err != nil {
			return err
		}
		out.Collection = c
		out.Delivery, err = readDelivery(ctx, tx, id)
		return err
	})
	if err != nil {
		return err
	}
	return writeJSON(w, http.StatusOK, out)
}

func (s *Server) listArtifacts(w http.ResponseWriter, r *http.Request) error {
	after, err := queryID(r, "after")
	if err != nil {
		return err
	}
	size, err := limit(r, 50, ledger.MaxPage)
	if err != nil {
		return err
	}
	out, err := s.db.Artifacts(r.Context(), collection(r), after, size)
	if err != nil {
		return err
	}
	return writeJSON(w, http.StatusOK, out)
}

func (s *Server) getArtifact(w http.ResponseWriter, r *http.Request) error {
	out, err := ledger.FindArtifact(r.Context(), s.db.Query(), collection(r), r.PathValue("id"))
	if err != nil {
		return err
	}
	return writeJSON(w, http.StatusOK, out)
}

func (s *Server) addArtifact(w http.ResponseWriter, r *http.Request) error {
	var input struct {
		ID          string `json:"id"`
		Description string `json:"description"`
	}
	if err := readJSON(w, r, &input); err != nil {
		return err
	}
	out, err := s.db.RegisterArtifact(r.Context(), collection(r), input.ID, input.Description)
	if err != nil {
		return err
	}
	return writeJSON(w, http.StatusCreated, out)
}

func (s *Server) submit(w http.ResponseWriter, r *http.Request) error {
	var input ledger.Write
	if err := readJSON(w, r, &input); err != nil {
		return err
	}
	out, err := s.write(r.Context(), collection(r), input)
	if err != nil {
		return err
	}
	status := http.StatusCreated
	if out.Reused {
		status = http.StatusOK
	}
	return writeJSON(w, status, out)
}

func (s *Server) point(w http.ResponseWriter, r *http.Request) error {
	version, err := number(r, "version", 0)
	if err != nil {
		return err
	}
	through, err := optional(r, "through")
	if err != nil {
		return err
	}
	out, err := s.views.Get(r.Context(), collection(r), projection.Point{
		Artifact: r.PathValue("artifact"), Label: r.PathValue("label"), Version: version, Through: through,
	})
	if err != nil {
		return err
	}
	return writeJSON(w, http.StatusOK, out)
}

func (s *Server) lookup(w http.ResponseWriter, r *http.Request) error {
	var input struct {
		Items   []projection.BatchItem `json:"items"`
		Through *int64                 `json:"through,omitempty"`
	}
	if err := readJSON(w, r, &input); err != nil {
		return err
	}
	out, err := s.views.GetMany(r.Context(), collection(r), input.Items, input.Through)
	if err != nil {
		return err
	}
	return writeJSON(w, http.StatusOK, out)
}

func (s *Server) compare(w http.ResponseWriter, r *http.Request) error {
	after, err := number(r, "after", 0)
	if err != nil {
		return err
	}
	through, err := optional(r, "through")
	if err != nil {
		return err
	}
	size, err := limit(r, 10, 100)
	if err != nil {
		return err
	}
	out, err := s.views.Compare(r.Context(), collection(r), after, through, size)
	if err != nil {
		return err
	}
	return writeJSON(w, http.StatusOK, out)
}

func (s *Server) integrity(w http.ResponseWriter, r *http.Request) error {
	through, err := optional(r, "through")
	if err != nil {
		return err
	}
	out, err := s.views.Integrity(r.Context(), collection(r), through)
	if err != nil {
		return err
	}
	return writeJSON(w, http.StatusOK, out)
}
