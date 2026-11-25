package watermark

import (
	"context"

	"github.com/jackc/pgx/v5"
	"tagweir/internal/ledger"
)

type ReceiptAudit struct {
	Subscription string              `json:"subscription"`
	Mode         string              `json:"mode"`
	Status       string              `json:"status"`
	After        int64               `json:"after"`
	Through      int64               `json:"through"`
	Expected     int64               `json:"expected"`
	Actual       int64               `json:"actual"`
	Missing      int64               `json:"missing"`
	Unexpected   int64               `json:"unexpected"`
	Mismatched   int64               `json:"mismatched"`
	Examples     []ReceiptDifference `json:"examples"`
}

type ReceiptDifference struct {
	Seq  int64  `json:"seq"`
	Type string `json:"type"`
}

func (s *Store) AuditReceipts(ctx context.Context, collection, id string, after int64, through *int64, samples int) (ReceiptAudit, error) {
	var out ReceiptAudit
	if after < 0 || samples < 1 || samples > 100 {
		return out, ledger.Fail(ledger.Invalid, "invalid receipt audit bounds")
	}
	err := s.db.View(ctx, func(tx pgx.Tx) error {
		sub, err := findSubscription(ctx, tx, collection, id)
		if err != nil {
			return err
		}
		out = ReceiptAudit{
			Subscription: id, Mode: sub.Mode, Status: sub.Status, After: max(after, sub.StartAfter),
			Through: sub.Through, Examples: make([]ReceiptDifference, 0, samples),
		}
		if through != nil {
			out.Through = *through
		}
		if out.Through < out.After || out.Through > sub.Through {
			return ledger.Fail(ledger.Invalid, "range lies outside processed subscription history")
		}
		return auditReceiptRange(ctx, tx, sub, samples, &out)
	})
	return out, err
}

// The audit derives expected effects from the original outbox rather than from
// inbox or receipts. Agreement between the two consumer-side tables alone can
// hide a gap introduced before receipt materialization.
const matchedReceipts = `
	WITH expected AS (
	    SELECT seq,event_id FROM outbox
	    WHERE collection=$1 AND seq>$3 AND seq<=$4
	      AND starts_with(envelope->'revision'->>'artifact',$5)
	      AND ($6='' OR envelope->'revision'->>'label'=$6)
	      AND ($7='all' OR envelope->'revision'->>'category'=$7)
	), actual AS (
	    SELECT seq,event_id FROM receipts
	    WHERE collection=$1 AND subscription=$2 AND seq>$3 AND seq<=$4
	), joined AS (
	    SELECT COALESCE(e.seq,a.seq) seq,e.event_id expected_id,a.event_id actual_id
	    FROM expected e FULL JOIN actual a USING(seq)
	)
`

func auditReceiptRange(ctx context.Context, tx pgx.Tx, sub Subscription, samples int, out *ReceiptAudit) error {
	args := []any{sub.Collection, sub.ID, out.After, out.Through, sub.ArtifactPrefix, sub.Label, sub.Mode}
	err := tx.QueryRow(ctx, matchedReceipts+`
		SELECT count(expected_id),count(actual_id),
		    count(*) FILTER(WHERE actual_id IS NULL),
		    count(*) FILTER(WHERE expected_id IS NULL),
		    count(*) FILTER(WHERE actual_id<>expected_id)
		FROM joined`, args...).Scan(&out.Expected, &out.Actual, &out.Missing, &out.Unexpected, &out.Mismatched)
	if err != nil || out.Missing+out.Unexpected+out.Mismatched == 0 {
		return err
	}
	rows, err := tx.Query(ctx, matchedReceipts+`
		SELECT seq,CASE WHEN expected_id IS NULL THEN 'unexpected'
		                WHEN actual_id IS NULL THEN 'missing' ELSE 'identity' END
		FROM joined WHERE actual_id IS DISTINCT FROM expected_id ORDER BY seq LIMIT $8`,
		append(args, samples)...)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var diff ReceiptDifference
		if err := rows.Scan(&diff.Seq, &diff.Type); err != nil {
			return err
		}
		out.Examples = append(out.Examples, diff)
	}
	return rows.Err()
}
