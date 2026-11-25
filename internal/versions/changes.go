package versions

import (
	"context"
	"net/http"
	"time"

	"github.com/jackc/pgx/v5"
	"tagweir/internal/ledger"
	"tagweir/internal/watermark"
)

type Position struct {
	Source    string `json:"source"`
	Epoch     int64  `json:"epoch"`
	Tail      int64  `json:"tail"`
	Published int64  `json:"published"`
	Received  int64  `json:"received"`
}

type Barrier struct {
	Epoch     int64
	Tail      int64
	Published int64
	Received  int64
}

func (b Barrier) met(p Position) bool {
	return p.Epoch >= b.Epoch && p.Tail >= b.Tail &&
		p.Published >= b.Published && p.Received >= b.Received
}

func readPosition(ctx context.Context, db *ledger.DB, id string) (Position, error) {
	var position Position
	err := db.View(ctx, func(tx pgx.Tx) error {
		coll, err := ledger.FindCollection(ctx, tx, id)
		if err != nil {
			return err
		}
		d, err := watermark.State(ctx, tx, id)
		if err != nil {
			return err
		}
		position = Position{Source: coll.Source, Epoch: coll.Epoch, Tail: coll.Tail,
			Published: d.Published, Received: d.Received}
		return nil
	})
	return position, err
}

func (s *Server) waitPosition(w http.ResponseWriter, r *http.Request) error {
	var barrier Barrier
	fields := []struct {
		name   string
		target *int64
	}{
		{"epoch", &barrier.Epoch},
		{"tail", &barrier.Tail},
		{"published", &barrier.Published},
		{"received", &barrier.Received},
	}
	for _, field := range fields {
		n, err := number(r, field.name, 0)
		if err != nil {
			return err
		}
		*field.target = n
	}
	ms, err := number(r, "wait_ms", 0)
	if err != nil {
		return err
	}
	if ms > 5000 {
		return ledger.Fail(ledger.Invalid, "wait_ms cannot exceed 5000")
	}
	timer := time.NewTimer(time.Duration(ms) * time.Millisecond)
	defer timer.Stop()
	tick := time.NewTicker(100 * time.Millisecond)
	defer tick.Stop()
	ctx := r.Context()
	for {
		position, err := readPosition(ctx, s.db, collection(r))
		if err != nil {
			return err
		}
		if barrier.met(position) || ms == 0 {
			return positionReply(w, position, barrier.met(position))
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-timer.C:
			return positionReply(w, position, false)
		case <-tick.C:
		}
	}
}

func positionReply(w http.ResponseWriter, position Position, met bool) error {
	return writeJSON(w, http.StatusOK, struct {
		Position
		Met bool `json:"met"`
	}{position, met})
}
