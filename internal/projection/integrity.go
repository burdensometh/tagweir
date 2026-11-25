package projection

import (
	"context"

	"github.com/jackc/pgx/v5"
	"tagweir/internal/ledger"
)

type Integrity struct {
	Collection  string    `json:"collection"`
	Through     int64     `json:"through"`
	CurrentTail int64     `json:"current_tail"`
	Source      string    `json:"source"`
	Findings    []Finding `json:"findings"`
}

type Finding struct {
	Area      string `json:"area"`
	Condition string `json:"condition"`
	Count     int64  `json:"count"`
	First     *int64 `json:"first,omitempty"`
}

func (s *Store) Integrity(ctx context.Context, collection string, through *int64) (Integrity, error) {
	result := Integrity{Collection: collection, Findings: make([]Finding, 0)}
	err := s.db.View(ctx, func(tx pgx.Tx) error {
		c, err := ledger.FindCollection(ctx, tx, collection)
		if err != nil {
			return err
		}
		result.CurrentTail = c.Tail
		result.Through = c.Tail
		result.Source = c.Source
		if through != nil {
			if *through < 0 || *through > c.Tail {
				return ledger.Fail(ledger.Invalid, "invalid integrity cut")
			}
			result.Through = *through
		}
		if err := inspectLedger(ctx, tx, &result); err != nil {
			return err
		}
		if err := inspectDelivery(ctx, tx, &result); err != nil {
			return err
		}
		if result.Through == result.CurrentTail {
			if err := inspectHeads(ctx, tx, &result, false); err != nil {
				return err
			}
			if err := inspectHeads(ctx, tx, &result, true); err != nil {
				return err
			}
			if err := inspectRoutes(ctx, tx, &result, c.Epoch); err != nil {
				return err
			}
		}
		return nil
	})
	return result, err
}

func addFindings(rows pgx.Rows, area string, result *Integrity) error {
	defer rows.Close()
	for rows.Next() {
		var f Finding
		f.Area = area
		if err := rows.Scan(&f.Condition, &f.Count, &f.First); err != nil {
			return err
		}
		if f.Count > 0 {
			result.Findings = append(result.Findings, f)
		}
	}
	return rows.Err()
}

func inspectLedger(ctx context.Context, tx pgx.Tx, result *Integrity) error {
	const checks = `
		WITH seen AS (
		    SELECT seq,previous,category,version,
		        lag(seq,1,0) OVER (PARTITION BY artifact,label,version ORDER BY seq) AS prior_seq,
		        max(version) OVER (PARTITION BY artifact,label ORDER BY seq
		             ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) AS prior_version,
		        lag(seq,1,0) OVER (ORDER BY seq) AS prior_item
		    FROM revisions WHERE collection=$1 AND seq<=$2
		)
		SELECT 'previous' AS fault,count(*),min(seq) FROM seen WHERE previous<>prior_seq
		UNION ALL
		SELECT 'historical_classification',count(*),min(seq) FROM seen
		WHERE category<>CASE WHEN version<prior_version THEN 'historical' ELSE 'current' END
		UNION ALL
		SELECT 'sequence_gap',COALESCE(sum(seq-prior_item-1),0)::bigint,min(prior_item+1)
		    FROM seen WHERE seq<>prior_item+1
		UNION ALL
		SELECT 'missing_tail',$2-COALESCE(max(seq),0),NULL::bigint FROM seen
	`
	rows, err := tx.Query(ctx, checks, result.Collection, result.Through)
	if err != nil {
		return err
	}
	return addFindings(rows, "ledger", result)
}

func inspectDelivery(ctx context.Context, tx pgx.Tx, result *Integrity) error {
	const checks = `
		WITH scope AS (
		    SELECT LEAST(published,$2) AS published,LEAST(received,$2) AS received
		    FROM delivery_state WHERE collection=$1
		), pub AS (
		    SELECT r.seq,o.sent_at,o.event_id,o.envelope
		    FROM revisions r LEFT JOIN outbox o USING(collection,seq)
		    WHERE r.collection=$1 AND r.seq<=$2
		), pending AS (
		    SELECT i.seq,i.event_id,i.envelope
		    FROM inbox i WHERE i.collection=$1 AND i.seq<=$2
		)
		SELECT 'missing_outbox',count(*),min(seq) FROM pub WHERE event_id IS NULL
		UNION ALL
		SELECT 'publication_gap',count(*),min(seq) FROM pub CROSS JOIN scope
		    WHERE seq<=published AND sent_at IS NULL
		UNION ALL
		SELECT 'receive_gap',count(*),min(p.seq) FROM pub p CROSS JOIN scope
		    LEFT JOIN pending i USING(seq) WHERE p.seq<=received AND i.seq IS NULL
		UNION ALL
		SELECT 'payload_mismatch',count(*),min(i.seq) FROM pending i LEFT JOIN pub p USING(seq)
		    WHERE p.event_id IS DISTINCT FROM i.event_id OR p.envelope IS DISTINCT FROM i.envelope
	`
	rows, err := tx.Query(ctx, checks, result.Collection, result.Through)
	if err != nil {
		return err
	}
	return addFindings(rows, "delivery", result)
}

func inspectHeads(ctx context.Context, tx pgx.Tx, result *Integrity, shadow bool) error {
	versions, heads := "version_heads", "heads"
	if shadow {
		versions, heads = "shadow_version_heads", "shadow_heads"
	}
	table := ledger.HistoryTable(shadow)
	sql := `
		WITH latest AS (
		    SELECT artifact,label,version,max(seq) AS seq
		    FROM ` + table + ` WHERE collection=$1 GROUP BY artifact,label,version
		), current_heads AS (
		    SELECT DISTINCT ON (artifact,label) artifact,label,version,seq
		    FROM latest ORDER BY artifact,label,version DESC
		), version_heads AS (
		    SELECT artifact,label,version,seq FROM ` + versions + ` WHERE collection=$1
		), actual_heads AS (
		    SELECT artifact,label,version,seq FROM ` + heads + ` WHERE collection=$1
		)
		SELECT 'version_head',count(*),min(COALESCE(l.seq,v.seq)) FROM latest l
		    FULL JOIN version_heads v USING(artifact,label,version) WHERE l.seq IS DISTINCT FROM v.seq
		UNION ALL
		SELECT 'current_head',count(*),min(COALESCE(c.seq,h.seq)) FROM current_heads c
		    FULL JOIN actual_heads h USING(artifact,label) WHERE (c.version,c.seq) IS DISTINCT FROM (h.version,h.seq)
	`
	// The ledger version_heads table has the same name as one CTE above.
	// PostgreSQL binds a CTE name only after its own non-recursive definition.
	rows, err := tx.Query(ctx, sql, result.Collection)
	if err != nil {
		return err
	}
	return addFindings(rows, table, result)
}

func inspectRoutes(ctx context.Context, tx pgx.Tx, result *Integrity, currentEpoch int64) error {
	const sql = `
		WITH changes AS (
		    SELECT epoch,source,request,actor,through,
		           lag(epoch,1,0) OVER (ORDER BY epoch) prior_epoch,
		           lag(through,1,0) OVER (ORDER BY epoch) prior_cut
		    FROM route_history WHERE collection=$1
		)
		SELECT 'epoch_gap',count(*),min(epoch) FROM changes WHERE epoch<>prior_epoch+1
		UNION ALL
		SELECT 'cut_regression',count(*),min(epoch) FROM changes WHERE through<prior_cut
		UNION ALL
		SELECT 'route_disagreement',CASE WHEN EXISTS(
		    SELECT 1 FROM changes WHERE epoch=$2 AND source=$3 AND through<=$4
		) THEN 0 ELSE 1 END,$2
		UNION ALL
		SELECT 'proposal_mismatch',count(*),min(h.epoch)
		FROM changes h LEFT JOIN proposals p
		  ON p.collection=$1 AND p.id=h.request AND p.state='applied'
		WHERE h.epoch>1 AND (p.resulting_epoch,p.destination,p.decided_by)
		    IS DISTINCT FROM (h.epoch,h.source,h.actor)
	`
	rows, err := tx.Query(ctx, sql, result.Collection, currentEpoch, result.Source, result.Through)
	if err != nil {
		return err
	}
	return addFindings(rows, "routing", result)
}
