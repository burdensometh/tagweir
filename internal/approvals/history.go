package approvals

import (
	"context"

	"github.com/jackc/pgx/v5"
	"tagweir/internal/ledger"
)

func (s *Service) History(ctx context.Context, collection string, after int64, limit int) ([]ledger.RouteChange, error) {
	if after < 0 || limit < 1 || limit > ledger.MaxPage {
		return nil, ledger.Fail(ledger.Invalid, "invalid route history bounds")
	}
	out := make([]ledger.RouteChange, 0)
	err := s.db.View(ctx, func(tx pgx.Tx) error {
		if _, err := ledger.FindCollection(ctx, tx, collection); err != nil {
			return err
		}
		rows, err := tx.Query(ctx, `
			SELECT collection,epoch,source,request,actor,through,changed_at
			FROM route_history WHERE collection=$1 AND epoch>$2 ORDER BY epoch LIMIT $3`,
			collection, after, limit)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var change ledger.RouteChange
			if err := rows.Scan(&change.Collection, &change.Epoch, &change.Source, &change.Request, &change.Actor,
				&change.Through, &change.ChangedAt); err != nil {
				return err
			}
			out = append(out, change)
		}
		return rows.Err()
	})
	return out, err
}

func (s *Service) List(ctx context.Context, collection, after, state string, limit int) ([]Proposal, error) {
	if state != "" && state != "pending" && state != "applied" && state != "withdrawn" {
		return nil, ledger.Fail(ledger.Invalid, "invalid proposal state")
	}
	if limit < 1 || limit > ledger.MaxPage {
		return nil, ledger.Fail(ledger.Invalid, "invalid proposal page size")
	}
	out := make([]Proposal, 0)
	err := s.db.View(ctx, func(tx pgx.Tx) error {
		if _, err := ledger.FindCollection(ctx, tx, collection); err != nil {
			return err
		}
		rows, err := tx.Query(ctx, "SELECT "+proposalFields+` FROM proposals
			WHERE collection=$1 AND id>$2 AND ($3='' OR state=$3) ORDER BY id LIMIT $4`,
			collection, after, state, limit)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			proposal, err := parseProposal(rows)
			if err != nil {
				return err
			}
			out = append(out, proposal)
		}
		return rows.Err()
	})
	return out, err
}
