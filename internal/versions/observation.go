package versions

import (
	"net/http"
	"strconv"

	"tagweir/internal/ledger"
)

func (s *Server) coverage(w http.ResponseWriter, r *http.Request) error {
	out, err := s.backfill.Coverage(r.Context(), collection(r))
	return reply(w, http.StatusOK, out, err)
}

func (s *Server) deliveryReport(w http.ResponseWriter, r *http.Request) error {
	out, err := s.delivery.Report(r.Context(), collection(r))
	return reply(w, http.StatusOK, out, err)
}

func (s *Server) eventStatus(w http.ResponseWriter, r *http.Request) error {
	seq, err := strconv.ParseInt(r.PathValue("seq"), 10, 64)
	if err != nil || seq < 1 {
		return ledger.Fail(ledger.Invalid, "event revision must be a positive integer")
	}
	out, err := s.delivery.EventStatus(r.Context(), collection(r), seq)
	return reply(w, http.StatusOK, out, err)
}
