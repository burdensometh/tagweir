package approvals

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"tagweir/internal/backfill"
	"tagweir/internal/ledger"
)

type Request struct {
	ID            string `json:"id"`
	ExpectedEpoch int64  `json:"expected_epoch"`
	Destination   string `json:"destination"`
	Requester     string `json:"requester"`
	Reason        string `json:"reason"`
}

type Proposal struct {
	Collection string `json:"collection"`
	Request
	RequiresThrough int64      `json:"requires_through"`
	State           string     `json:"state"`
	DecidedBy       string     `json:"decided_by,omitempty"`
	ResultingEpoch  *int64     `json:"resulting_epoch,omitempty"`
	CreatedAt       time.Time  `json:"created_at"`
	DecidedAt       *time.Time `json:"decided_at,omitempty"`
}

const proposalFields = "collection,id,expected_epoch,destination,requester,reason,requires_through,state,decided_by,resulting_epoch,created_at,decided_at"

func parseProposal(row ledger.Scanner) (Proposal, error) {
	var p Proposal
	err := row.Scan(&p.Collection, &p.ID, &p.ExpectedEpoch, &p.Destination, &p.Requester,
		&p.Reason, &p.RequiresThrough, &p.State, &p.DecidedBy, &p.ResultingEpoch, &p.CreatedAt, &p.DecidedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return p, ledger.Fail(ledger.Missing, "route proposal does not exist")
	}
	return p, err
}

func (r Request) validate() error {
	if err := ledger.ValidateID("proposal", r.ID); err != nil {
		return err
	}
	if err := ledger.ValidateID("requester", r.Requester); err != nil {
		return err
	}
	if err := ledger.ValidateText("reason", r.Reason, 512, false); err != nil {
		return err
	}
	if r.ExpectedEpoch < 1 || (r.Destination != "legacy" && r.Destination != "projection") {
		return ledger.Fail(ledger.Invalid, "supply a positive expected_epoch and a valid destination")
	}
	return nil
}

type Service struct {
	db *ledger.DB
}

func New(db *ledger.DB) *Service {
	return &Service{db: db}
}

func get(ctx context.Context, q ledger.Query, collection, id string) (Proposal, error) {
	return parseProposal(q.QueryRow(ctx, "SELECT "+proposalFields+" FROM proposals WHERE collection=$1 AND id=$2", collection, id))
}

func (s *Service) Get(ctx context.Context, collection, id string) (Proposal, error) {
	return get(ctx, s.db.Query(), collection, id)
}

func (s *Service) Create(ctx context.Context, collection string, req Request) (Proposal, error) {
	if err := req.validate(); err != nil {
		return Proposal{}, err
	}
	var out Proposal
	err := s.db.WriteTx(ctx, func(tx pgx.Tx) error {
		coll, err := ledger.LockCollection(ctx, tx, collection)
		if err != nil {
			return err
		}
		row, err := get(ctx, tx, collection, req.ID)
		if err == nil {
			if row.Request != req {
				return ledger.Fail(ledger.Conflict, "proposal id already has a different request")
			}
			out = row
			return nil
		}
		if !ledger.IsCode(err, ledger.Missing) {
			return err
		}
		if req.ExpectedEpoch != coll.Epoch || req.Destination == coll.Source {
			return ledger.Fail(ledger.Conflict, "proposal does not match an available change at epoch %d", coll.Epoch)
		}
		out, err = parseProposal(tx.QueryRow(ctx, `
			INSERT INTO proposals (collection,id,expected_epoch,destination,requester,reason,requires_through)
			VALUES ($1,$2,$3,$4,$5,$6,$7) RETURNING `+proposalFields,
			collection, req.ID, req.ExpectedEpoch, req.Destination, req.Requester, req.Reason, coll.Tail))
		return err
	})
	return out, err
}

func (s *Service) Approve(ctx context.Context, collection, id, actor string) (Proposal, error) {
	if err := ledger.ValidateID("actor", actor); err != nil {
		return Proposal{}, err
	}
	var out Proposal
	err := s.db.WriteTx(ctx, func(tx pgx.Tx) error {
		coll, err := ledger.LockCollection(ctx, tx, collection)
		if err != nil {
			return err
		}
		p, err := get(ctx, tx, collection, id)
		if err != nil {
			return err
		}
		if p.Requester == actor {
			return ledger.Fail(ledger.Forbidden, "route change requires a reviewer different from the requester")
		}
		if p.State == "applied" && p.DecidedBy == actor {
			out = p
			return nil
		}
		if p.State != "pending" || coll.Epoch != p.ExpectedEpoch {
			return ledger.Fail(ledger.Conflict, "proposal is no longer applicable at the current epoch")
		}
		if err := readiness(ctx, tx, coll, p); err != nil {
			return err
		}
		newEpoch := coll.Epoch + 1
		if _, err := tx.Exec(ctx, "UPDATE collections SET source=$2,epoch=$3 WHERE id=$1",
			collection, p.Destination, newEpoch); err != nil {
			return err
		}
		_, err = tx.Exec(ctx, `
			INSERT INTO route_history(collection,epoch,source,request,actor,through)
			VALUES ($1,$2,$3,$4,$5,$6)`, collection, newEpoch, p.Destination, p.ID, actor, coll.Tail)
		if err != nil {
			return err
		}
		out, err = parseProposal(tx.QueryRow(ctx, `
			UPDATE proposals SET state='applied',decided_by=$3,resulting_epoch=$4,decided_at=clock_timestamp()
			WHERE collection=$1 AND id=$2 RETURNING `+proposalFields, collection, id, actor, newEpoch))
		return err
	})
	return out, err
}

func readiness(ctx context.Context, q ledger.Query, c ledger.Collection, p Proposal) error {
	if p.Destination == "legacy" {
		return nil
	}
	job, err := backfill.Find(ctx, q, c.ID)
	if ledger.IsCode(err, ledger.Missing) {
		return ledger.Fail(ledger.Behind, "projection backfill has not been started")
	}
	if err != nil {
		return err
	}
	if c.MirrorAfter == nil || *c.MirrorAfter != job.Through || !job.Complete() {
		return ledger.Fail(ledger.Behind, "projection coverage is %d through %d", job.Cursor, job.Through)
	}
	var published int64
	if err := q.QueryRow(ctx, "SELECT published FROM delivery_state WHERE collection=$1", c.ID).Scan(&published); err != nil {
		return err
	}
	if published < p.RequiresThrough {
		return ledger.Fail(ledger.Behind, "publication is at %d and proposal requires %d", published, p.RequiresThrough)
	}
	return nil
}

func (s *Service) Withdraw(ctx context.Context, collection, id, actor string) (Proposal, error) {
	if err := ledger.ValidateID("actor", actor); err != nil {
		return Proposal{}, err
	}
	var out Proposal
	err := s.db.WriteTx(ctx, func(tx pgx.Tx) error {
		if _, err := ledger.LockCollection(ctx, tx, collection); err != nil {
			return err
		}
		p, err := get(ctx, tx, collection, id)
		if err != nil {
			return err
		}
		if p.Requester != actor {
			return ledger.Fail(ledger.Forbidden, "only the requester can withdraw this proposal")
		}
		if p.State == "withdrawn" {
			out = p
			return nil
		}
		if p.State != "pending" {
			return ledger.Fail(ledger.Conflict, "an applied route change needs a new proposal to reverse")
		}
		out, err = parseProposal(tx.QueryRow(ctx, `
			UPDATE proposals SET state='withdrawn',decided_by=$3,decided_at=clock_timestamp()
			WHERE collection=$1 AND id=$2 RETURNING `+proposalFields, collection, id, actor))
		return err
	})
	return out, err
}
