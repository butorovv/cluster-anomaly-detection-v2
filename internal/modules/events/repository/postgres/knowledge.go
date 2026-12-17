package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/butorovv/cluster-anomaly-detection-v2/internal/modules/detection/group"
	events "github.com/butorovv/cluster-anomaly-detection-v2/internal/modules/events/domain"
	"github.com/butorovv/cluster-anomaly-detection-v2/internal/modules/knowledge"
	"github.com/butorovv/cluster-anomaly-detection-v2/internal/platform/pgcleanup"
	"github.com/jackc/pgx/v5"
)

func (s MasterStore) KnowledgeInput(ctx context.Context, selected knowledge.Selection) (knowledge.Input, error) {
	identity, err := s.Identity(ctx, selected.ExecutionID)
	if errors.Is(err, pgx.ErrNoRows) {
		return knowledge.Input{}, knowledge.ErrNotFound
	}
	if err != nil {
		return knowledge.Input{}, err
	}
	out := knowledge.Input{ExecutionID: selected.ExecutionID, Identity: identity, Group: selected.Group, Tick: selected.Tick}
	tx, err := s.DB.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		return knowledge.Input{}, err
	}
	defer pgcleanup.Rollback(tx)
	if selected.EventID != "" {
		var payload []byte
		err = tx.QueryRow(ctx, `SELECT payload FROM cad_v2.master_events
 WHERE execution_id=$1::uuid AND event_id=$2 AND terminal`, selected.ExecutionID, selected.EventID).Scan(&payload)
		if errors.Is(err, pgx.ErrNoRows) {
			return knowledge.Input{}, knowledge.ErrNotFound
		}
		if err != nil {
			return knowledge.Input{}, err
		}
		out.Event = &group.RBI2Event{}
		if err := json.Unmarshal(payload, out.Event); err != nil {
			return knowledge.Input{}, fmt.Errorf("decode diagnostic event: %w", err)
		}
	}
	if err := knowledge.ValidateContext(selected, identity, out.Event); err != nil {
		return knowledge.Input{}, err
	}
	rows, err := tx.Query(ctx, `SELECT payload FROM cad_v2.master_results
 WHERE execution_id=$1::uuid AND tick=$2 ORDER BY group_id`, selected.ExecutionID, selected.Tick)
	if err != nil {
		return knowledge.Input{}, err
	}
	out.Results, err = readKnowledgeRows(rows)
	if err != nil {
		return knowledge.Input{}, err
	}
	refs := knowledge.WitnessTicks(out.Results)
	if len(refs) > 0 {
		groups, ticks := make([]string, 0, len(refs)), make([]time.Time, 0, len(refs))
		for _, ref := range refs {
			groups, ticks = append(groups, ref.Group), append(ticks, ref.Tick)
		}
		rows, err = tx.Query(ctx, `SELECT r.payload FROM unnest($2::text[], $3::timestamptz[]) AS source(group_id,tick)
 JOIN cad_v2.master_results r USING(group_id,tick)
 WHERE r.execution_id=$1::uuid ORDER BY r.tick,r.group_id`, selected.ExecutionID, groups, ticks)
		if err != nil {
			return knowledge.Input{}, err
		}
		extra, err := readKnowledgeRows(rows)
		if err != nil {
			return knowledge.Input{}, err
		}
		out.Results = append(out.Results, extra...)
	}
	if err := tx.Commit(ctx); err != nil {
		return knowledge.Input{}, err
	}
	return out, nil
}

func readKnowledgeRows(rows pgx.Rows) ([]events.GroupResult, error) {
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (events.GroupResult, error) {
		var result events.GroupResult
		var payload []byte
		if err := row.Scan(&payload); err != nil {
			return result, err
		}
		if err := json.Unmarshal(payload, &result); err != nil {
			return result, fmt.Errorf("decode diagnostic result: %w", err)
		}
		return result, nil
	})
}
