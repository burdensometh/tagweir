package versions

import (
	"context"
	"net/http"

	"github.com/jackc/pgx/v5"
	"tagweir/internal/ledger"
	"tagweir/internal/projection"
)

// restore runs the operator restore command. The companion mirrors the
// restore revision into the live projection when mirroring is active but
// never stages an outbox event, so restores cannot be (re)published.
func (s *Server) restore(w http.ResponseWriter, r *http.Request) error {
	var input ledger.Restore
	if err := readJSON(w, r, &input); err != nil {
		return err
	}
	out, err := s.db.Restore(r.Context(), collection(r), input,
		func(ctx context.Context, tx pgx.Tx, coll ledger.Collection, rev ledger.Revision) error {
			if coll.MirrorAfter == nil {
				return nil
			}
			return projection.ApplyRestore(ctx, tx, rev)
		})
	if err != nil {
		return err
	}
	status := http.StatusCreated
	if out.Reused {
		status = http.StatusOK
	}
	return writeJSON(w, status, out)
}

func (s *Server) getRestoreReceipt(w http.ResponseWriter, r *http.Request) error {
	out, err := s.db.RestoreResult(r.Context(), collection(r), r.PathValue("id"))
	return reply(w, http.StatusOK, out, err)
}
