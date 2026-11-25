package versions

import (
	"context"
	"net/http"

	"tagweir/internal/approvals"
	"tagweir/internal/ledger"
	"tagweir/internal/watermark"
)

func (s *Server) startBackfill(w http.ResponseWriter, r *http.Request) error {
	var input struct {
		PageSize int  `json:"page_size"`
		Paused   bool `json:"paused"`
	}
	if err := readJSON(w, r, &input); err != nil {
		return err
	}
	if input.PageSize == 0 {
		input.PageSize = 100
	}
	out, err := s.backfill.Start(r.Context(), collection(r), input.PageSize, input.Paused)
	return reply(w, http.StatusCreated, out, err)
}

func reply(w http.ResponseWriter, status int, data any, err error) error {
	if err != nil {
		return err
	}
	return writeJSON(w, status, data)
}

func (s *Server) getBackfill(w http.ResponseWriter, r *http.Request) error {
	out, err := s.backfill.Get(r.Context(), collection(r))
	return reply(w, http.StatusOK, out, err)
}

func (s *Server) pauseBackfill(w http.ResponseWriter, r *http.Request) error {
	out, err := s.backfill.SetPaused(r.Context(), collection(r), true)
	return reply(w, http.StatusOK, out, err)
}

func (s *Server) resumeBackfill(w http.ResponseWriter, r *http.Request) error {
	out, err := s.backfill.SetPaused(r.Context(), collection(r), false)
	return reply(w, http.StatusOK, out, err)
}

func (s *Server) stepBackfill(w http.ResponseWriter, r *http.Request) error {
	out, err := s.backfill.Step(r.Context(), collection(r), true)
	return reply(w, http.StatusOK, out, err)
}

func (s *Server) witnesses(w http.ResponseWriter, r *http.Request) error {
	size, err := limit(r, 100, ledger.MaxPage)
	if err != nil {
		return err
	}
	after, err := number(r, "after", 0)
	if err != nil {
		return err
	}
	out, err := s.backfill.Witnesses(r.Context(), collection(r), after, size)
	return reply(w, http.StatusOK, out, err)
}

func (s *Server) createRoute(w http.ResponseWriter, r *http.Request) error {
	var input approvals.Request
	if err := readJSON(w, r, &input); err != nil {
		return err
	}
	out, err := s.proposals.Create(r.Context(), collection(r), input)
	return reply(w, http.StatusCreated, out, err)
}

func (s *Server) routeHistory(w http.ResponseWriter, r *http.Request) error {
	size, err := limit(r, 50, ledger.MaxPage)
	if err != nil {
		return err
	}
	after, err := number(r, "after", 0)
	if err != nil {
		return err
	}
	out, err := s.proposals.History(r.Context(), collection(r), after, size)
	return reply(w, http.StatusOK, out, err)
}

func (s *Server) proposalsList(w http.ResponseWriter, r *http.Request) error {
	size, err := limit(r, 50, ledger.MaxPage)
	if err != nil {
		return err
	}
	after, err := queryID(r, "after")
	if err != nil {
		return err
	}
	out, err := s.proposals.List(r.Context(), collection(r), after, r.URL.Query().Get("state"), size)
	return reply(w, http.StatusOK, out, err)
}

func (s *Server) getProposal(w http.ResponseWriter, r *http.Request) error {
	out, err := s.proposals.Get(r.Context(), collection(r), r.PathValue("id"))
	return reply(w, http.StatusOK, out, err)
}

func actor(w http.ResponseWriter, r *http.Request) (string, error) {
	var input struct {
		Actor string `json:"actor"`
	}
	err := readJSON(w, r, &input)
	return input.Actor, err
}

func (s *Server) approveRoute(w http.ResponseWriter, r *http.Request) error {
	person, err := actor(w, r)
	if err != nil {
		return err
	}
	out, err := s.proposals.Approve(r.Context(), collection(r), r.PathValue("id"), person)
	return reply(w, http.StatusOK, out, err)
}

func (s *Server) withdrawRoute(w http.ResponseWriter, r *http.Request) error {
	person, err := actor(w, r)
	if err != nil {
		return err
	}
	out, err := s.proposals.Withdraw(r.Context(), collection(r), r.PathValue("id"), person)
	return reply(w, http.StatusOK, out, err)
}

func readDelivery(ctx context.Context, q ledger.Query, collection string) (ledger.Delivery, error) {
	return watermark.State(ctx, q, collection)
}

func (s *Server) deliveryState(w http.ResponseWriter, r *http.Request) error {
	out, err := s.delivery.State(r.Context(), collection(r))
	return reply(w, http.StatusOK, out, err)
}

func (s *Server) subscribe(w http.ResponseWriter, r *http.Request) error {
	var input watermark.Join
	if err := readJSON(w, r, &input); err != nil {
		return err
	}
	out, err := s.delivery.Join(r.Context(), collection(r), input)
	return reply(w, http.StatusCreated, out, err)
}

func (s *Server) listSubscriptions(w http.ResponseWriter, r *http.Request) error {
	size, err := limit(r, 50, ledger.MaxPage)
	if err != nil {
		return err
	}
	after, err := queryID(r, "after")
	if err != nil {
		return err
	}
	out, err := s.delivery.List(r.Context(), collection(r), after, size)
	return reply(w, http.StatusOK, out, err)
}

func (s *Server) getSubscription(w http.ResponseWriter, r *http.Request) error {
	out, err := s.delivery.Subscription(r.Context(), collection(r), r.PathValue("id"))
	return reply(w, http.StatusOK, out, err)
}

func (s *Server) pauseSubscription(w http.ResponseWriter, r *http.Request) error {
	out, err := s.delivery.Pause(r.Context(), collection(r), r.PathValue("id"), true)
	return reply(w, http.StatusOK, out, err)
}

func (s *Server) resumeSubscription(w http.ResponseWriter, r *http.Request) error {
	out, err := s.delivery.Pause(r.Context(), collection(r), r.PathValue("id"), false)
	return reply(w, http.StatusOK, out, err)
}

func (s *Server) receipts(w http.ResponseWriter, r *http.Request) error {
	size, err := limit(r, 100, ledger.MaxPage)
	if err != nil {
		return err
	}
	after, err := number(r, "after", 0)
	if err != nil {
		return err
	}
	through, err := optional(r, "through")
	if err != nil {
		return err
	}
	out, err := s.delivery.Receipts(r.Context(), collection(r), r.PathValue("id"), after, through, size)
	return reply(w, http.StatusOK, out, err)
}
