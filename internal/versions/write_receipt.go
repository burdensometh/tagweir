package versions

import "net/http"

func (s *Server) getWriteReceipt(w http.ResponseWriter, r *http.Request) error {
	out, err := s.db.WriteResult(r.Context(), collection(r), r.PathValue("id"))
	return reply(w, http.StatusOK, out, err)
}

func (s *Server) auditReceipts(w http.ResponseWriter, r *http.Request) error {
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
	out, err := s.delivery.AuditReceipts(r.Context(), collection(r), r.PathValue("id"), after, through, size)
	return reply(w, http.StatusOK, out, err)
}
