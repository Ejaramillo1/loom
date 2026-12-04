package eventlog

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"
)

// SQLTrajectoryStore uses shared SQL semantics; Postgres additionally sets the
// RLS principal for every transaction. It never touches recovery log tables.
type SQLTrajectoryStore struct {
	db       *sql.DB
	postgres bool
}

func NewSQLTrajectoryStore(db *sql.DB, postgres bool) *SQLTrajectoryStore {
	return &SQLTrajectoryStore{db: db, postgres: postgres}
}
func (s *SQLTrajectoryStore) q(q string) string {
	if !s.postgres {
		return q
	}
	var b strings.Builder
	n := 0
	for _, r := range q {
		if r == '?' {
			n++
			fmt.Fprintf(&b, "$%d", n)
		} else {
			b.WriteRune(r)
		}
	}
	return b.String()
}
func (s *SQLTrajectoryStore) tx(ctx context.Context, owner string, f func(*sql.Tx) error) error {
	if owner == "" {
		return ErrTrajectoryDenied
	}
	t, e := s.db.BeginTx(ctx, nil)
	if e != nil {
		return e
	}
	defer t.Rollback()
	if s.postgres {
		if _, e = t.ExecContext(ctx, "SELECT pg_catalog.set_config('app.current_user_id', $1, true)", owner); e != nil {
			return e
		}
	}
	if e = f(t); e != nil {
		return e
	}
	return t.Commit()
}

const metaCols = "project,trace_id,source_instance_id,source_session_id,root_source_session_id,parent_source_session_id,source_format_version,schema_version,header_json,inherited_event_count,loom_session_id,root_trace_id,next_seq,created_at,updated_at"

type scanner interface{ Scan(...any) error }

func scanMeta(r scanner) (m TrajectoryMetadata, e error) {
	e = r.Scan(&m.Project, &m.TraceID, &m.SourceInstanceID, &m.SourceSessionID, &m.RootSourceSessionID, &m.ParentSourceSessionID, &m.SourceFormatVersion, &m.SchemaVersion, &m.HeaderJSON, &m.InheritedEventCount, &m.LoomSessionID, &m.RootTraceID, &m.NextSeq, &m.CreatedAt, &m.UpdatedAt)
	if errors.Is(e, sql.ErrNoRows) {
		e = ErrTrajectoryNotFound
	}
	return
}
func (s *SQLTrajectoryStore) get(ctx context.Context, t *sql.Tx, owner, p, id string, lock bool) (TrajectoryMetadata, error) {
	q := "SELECT " + metaCols + " FROM trajectory_streams WHERE owner_id=? AND project=? AND trace_id=?"
	if lock && s.postgres {
		q += " FOR UPDATE"
	}
	return scanMeta(t.QueryRowContext(ctx, s.q(q), owner, p, id))
}
func (s *SQLTrajectoryStore) AppendBatch(ctx context.Context, owner string, in TrajectoryAppend) (ack TrajectoryAck, err error) {
	m, events, err := ValidateTrajectory(owner, in)
	if err != nil {
		return ack, err
	}
	err = s.tx(ctx, owner, func(t *sql.Tx) error {
		// INSERT is the first write; SQLite takes its writer lock before reading.
		// Postgres locks the stream row after insert-or-conflict.
		now := time.Now().UTC().Format("2006-01-02T15:04:05.000000000Z")
		if s.postgres {
			if _, e := t.ExecContext(ctx, "SELECT pg_advisory_xact_lock(hashtext($1),hashtext($2))", owner, m.Project); e != nil {
				return e
			}
		}
		if m.LoomSessionID != "" {
			var one int
			e := t.QueryRowContext(ctx, s.q("SELECT 1 FROM sessions WHERE id=? AND user_id=?"), m.LoomSessionID, owner).Scan(&one)
			if errors.Is(e, sql.ErrNoRows) {
				return ErrTrajectoryDenied
			}
			if e != nil {
				return e
			}
		}
		_, e := t.ExecContext(ctx, s.q("INSERT INTO trajectory_streams(owner_id,"+metaCols+") VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?) ON CONFLICT(owner_id,project,trace_id) DO NOTHING"), owner, m.Project, m.TraceID, m.SourceInstanceID, m.SourceSessionID, m.RootSourceSessionID, m.ParentSourceSessionID, m.SourceFormatVersion, m.SchemaVersion, m.HeaderJSON, m.InheritedEventCount, m.LoomSessionID, m.RootTraceID, 0, now, now)
		if e != nil {
			return e
		}
		current, e := s.get(ctx, t, owner, m.Project, m.TraceID, true)
		if e != nil {
			return e
		}
		if !SameTrajectory(current, m) {
			return ErrTrajectoryConflict
		}
		// Validate known ancestry (including late arriving parents). Serialize ancestry
		// writes per owner/project on Postgres using a transaction advisory lock.

		rows, e := t.QueryContext(ctx, s.q("SELECT source_session_id,parent_source_session_id,root_source_session_id FROM trajectory_streams WHERE owner_id=? AND project=? AND source_instance_id=?"), owner, m.Project, m.SourceInstanceID)
		if e != nil {
			return e
		}
		type edge struct{ parent, root string }
		graph := map[string]edge{}
		for rows.Next() {
			var id string
			var a edge
			if e = rows.Scan(&id, &a.parent, &a.root); e != nil {
				rows.Close()
				return e
			}
			graph[id] = a
		}
		e = rows.Err()
		rows.Close()
		if e != nil {
			return e
		}
		for id, a := range graph {
			seen := map[string]bool{id: true}
			for p := a.parent; p != ""; {
				if seen[p] {
					return ErrTrajectoryConflict
				}
				seen[p] = true
				v, ok := graph[p]
				if !ok {
					break
				}
				if v.root != a.root {
					return ErrTrajectoryConflict
				}
				p = v.parent
			}
		}
		for _, ev := range events {
			if ev.SourceSeq < current.NextSeq {
				var raw, hash string
				e = t.QueryRowContext(ctx, s.q("SELECT event_json,content_hash FROM trajectory_events WHERE owner_id=? AND project=? AND trace_id=? AND source_seq=?"), owner, m.Project, m.TraceID, ev.SourceSeq).Scan(&raw, &hash)
				if e != nil {
					return e
				}
				if raw != ev.EventJSON || hash != ev.ContentHash {
					return ErrTrajectoryConflict
				}
				ack.DeduplicatedCount++
				continue
			}
			if ev.SourceSeq != current.NextSeq {
				return fmt.Errorf("%w: expected %d", ErrTrajectoryGap, current.NextSeq)
			}
			_, e = t.ExecContext(ctx, s.q("INSERT INTO trajectory_events(owner_id,project,trace_id,source_seq,event_type,occurred_at_ms,event_json,content_hash,recorded_at) VALUES(?,?,?,?,?,?,?,?,?)"), owner, m.Project, m.TraceID, ev.SourceSeq, ev.EventType, ev.OccurredAtMS, ev.EventJSON, ev.ContentHash, now)
			if e != nil {
				return e
			}
			current.NextSeq++
			ack.AcceptedCount++
		}
		if ack.AcceptedCount > 0 {
			_, e = t.ExecContext(ctx, s.q("UPDATE trajectory_streams SET next_seq=?,updated_at=? WHERE owner_id=? AND project=? AND trace_id=?"), current.NextSeq, now, owner, m.Project, m.TraceID)
			if e != nil {
				return e
			}
			current.UpdatedAt = now
		}
		ack.Metadata = current
		return nil
	})
	if err != nil {
		return TrajectoryAck{}, err
	}
	return
}
func (s *SQLTrajectoryStore) Get(ctx context.Context, owner, p, id string) (m TrajectoryMetadata, err error) {
	if !ValidTrajectoryProject(p) || !ValidTraceID(id) {
		return m, ErrTrajectoryInvalid
	}
	err = s.tx(ctx, owner, func(t *sql.Tx) error { var e error; m, e = s.get(ctx, t, owner, p, id, false); return e })
	return
}
func (s *SQLTrajectoryStore) ReadPage(ctx context.Context, owner, p, id, cursor string, limit int) (out TrajectoryPage, err error) {
	if !ValidTrajectoryProject(p) || !ValidTraceID(id) {
		return out, ErrTrajectoryInvalid
	}
	last := int64(-1)
	if cursor != "" {
		var v []json.RawMessage
		if DecodeTrajectoryCursor(cursor, &v) != nil || len(v) != 4 {
			return out, ErrTrajectoryInvalid
		}
		var version int
		var cp, ci string
		if json.Unmarshal(v[0], &version) != nil || json.Unmarshal(v[1], &cp) != nil || json.Unmarshal(v[2], &ci) != nil || json.Unmarshal(v[3], &last) != nil || version != 1 || cp != p || ci != id || last < -1 {
			return out, ErrTrajectoryInvalid
		}
	}
	err = s.tx(ctx, owner, func(t *sql.Tx) error {
		m, e := s.get(ctx, t, owner, p, id, false)
		if e != nil {
			return e
		}
		out.Metadata = m
		out.Coverage = "contiguous"
		out.SnapshotHighWatermark = m.NextSeq - 1
		if last > out.SnapshotHighWatermark {
			return ErrTrajectoryInvalid
		}
		out.Events = []TrajectoryEvent{}
		size := 0
		rows, e := t.QueryContext(ctx, s.q("SELECT source_seq,event_type,occurred_at_ms,event_json,content_hash,recorded_at FROM trajectory_events WHERE owner_id=? AND project=? AND trace_id=? AND source_seq>? AND source_seq<=? ORDER BY source_seq LIMIT ?"), owner, p, id, last, out.SnapshotHighWatermark, TrajectoryLimit(limit))
		if e != nil {
			return e
		}
		defer rows.Close()
		for rows.Next() {
			var ev TrajectoryEvent
			if e = rows.Scan(&ev.SourceSeq, &ev.EventType, &ev.OccurredAtMS, &ev.EventJSON, &ev.ContentHash, &ev.RecordedAt); e != nil {
				return e
			}
			if size+len(ev.EventJSON) > MaxTrajectoryBytes && len(out.Events) > 0 {
				break
			}
			if ev.SourceSeq != last+1 {
				return ErrTrajectoryGap
			}
			size += len(ev.EventJSON)
			last = ev.SourceSeq
			ev.EventID = fmt.Sprintf("%s:%d", id, last)
			out.Events = append(out.Events, ev)
		}
		if e = rows.Err(); e != nil {
			return e
		}
		out.HasMore = last < out.SnapshotHighWatermark
		if len(out.Events) == 0 && out.HasMore {
			return ErrTrajectoryGap
		}
		out.NextCursor = EncodeTrajectoryCursor([]any{1, p, id, last})
		return nil
	})
	return
}
func (s *SQLTrajectoryStore) List(ctx context.Context, owner, p, root, cursor string, limit int) (out TrajectoryList, err error) {
	if !ValidTrajectoryProject(p) || (root != "" && !ValidTraceID(root)) {
		return out, ErrTrajectoryInvalid
	}
	at, id := "", ""
	if cursor != "" {
		var v []json.RawMessage
		var version int
		var cp, cr string
		if DecodeTrajectoryCursor(cursor, &v) != nil || len(v) != 5 || json.Unmarshal(v[0], &version) != nil || json.Unmarshal(v[1], &cp) != nil || json.Unmarshal(v[2], &cr) != nil || json.Unmarshal(v[3], &at) != nil || json.Unmarshal(v[4], &id) != nil || version != 1 || cp != p || cr != root || !ValidTraceID(id) {
			return out, ErrTrajectoryInvalid
		}
	}
	err = s.tx(ctx, owner, func(t *sql.Tx) error {
		q := "SELECT " + metaCols + " FROM trajectory_streams WHERE owner_id=? AND project=?"
		args := []any{owner, p}
		if root == "" {
			q += " AND trace_id=root_trace_id"
		} else {
			q += " AND root_trace_id=?"
			args = append(args, root)
		}
		q += " AND (created_at>? OR (created_at=? AND trace_id>?)) ORDER BY created_at,trace_id LIMIT ?"
		n := TrajectoryLimit(limit)
		args = append(args, at, at, id, n+1)
		rows, e := t.QueryContext(ctx, s.q(q), args...)
		if e != nil {
			return e
		}
		defer rows.Close()
		out.Trajectories = []TrajectoryMetadata{}
		for rows.Next() {
			m, e := scanMeta(rows)
			if e != nil {
				return e
			}
			if len(out.Trajectories) == n {
				out.HasMore = true
				break
			}
			out.Trajectories = append(out.Trajectories, m)
			at, id = m.CreatedAt, m.TraceID
		}
		if e = rows.Err(); e != nil {
			return e
		}
		if id != "" {
			out.NextCursor = EncodeTrajectoryCursor([]any{1, p, root, at, id})
		}
		return nil
	})
	return
}

var _ TrajectoryStore = (*SQLTrajectoryStore)(nil)
