// Copyright 2026 Teradata
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package sqlite

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"fmt"
	"time"

	loomv1 "github.com/teradata-labs/loom/gen/go/loom/v1"
	"github.com/teradata-labs/loom/internal/sqlitedriver"
	"github.com/teradata-labs/loom/pkg/feed"
)

// FeedStore implements feed.Store using SQLite. Idempotency is scoped to
// (principal, project, idempotency_key); the per-project sequence is assigned
// atomically inside the same transaction as the event insert.
type FeedStore struct {
	db *sql.DB
}

// NewFeedStore creates a new SQLite-backed feed ledger store.
func NewFeedStore(db *sql.DB) *FeedStore {
	return &FeedStore{db: db}
}

// Compile-time interface check.
var _ feed.Store = (*FeedStore)(nil)

func (s *FeedStore) Append(ctx context.Context, principal, project, eventID, contentHash, idempotencyKey string, envelope []byte) (*feed.Receipt, error) {
	// SQLite's busy_timeout does not resolve SQLITE_BUSY_SNAPSHOT, which a
	// deferred transaction hits when its snapshot is stale by the time it first
	// writes. Retry the complete transaction on busy contention with a bounded,
	// increasing backoff; every other error (conflict, validation, storage)
	// short-circuits immediately.
	const maxAttempts = 10
	for attempt := 1; ; attempt++ {
		receipt, err := s.appendOnce(ctx, principal, project, eventID, contentHash, idempotencyKey, envelope)
		if err == nil || !sqlitedriver.IsBusy(err) || attempt >= maxAttempts {
			return receipt, err
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(time.Duration(attempt) * 5 * time.Millisecond):
		}
	}
}

func (s *FeedStore) appendOnce(ctx context.Context, principal, project, eventID, contentHash, idempotencyKey string, envelope []byte) (*feed.Receipt, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, fmt.Errorf("begin feed append transaction: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	// Resolve idempotency before assigning a sequence.
	var existingEventID, existingHash string
	err = tx.QueryRowContext(ctx,
		`SELECT event_id, content_hash FROM feed_idempotency
		 WHERE principal = ? AND project = ? AND idempotency_key = ?`,
		principal, project, idempotencyKey,
	).Scan(&existingEventID, &existingHash)
	switch {
	case err == nil:
		if existingHash != contentHash {
			return nil, feed.ErrConflict
		}
		// Same key, same content: return the original receipt.
		r, err := s.receiptByEventID(ctx, tx, existingEventID)
		if err != nil {
			return nil, err
		}
		r.Deduplicated = true
		return r, nil
	case err != sql.ErrNoRows:
		return nil, fmt.Errorf("resolve feed idempotency: %w", err)
	}

	// Assign the next per-project sequence.
	var maxSeq sql.NullInt64
	if err := tx.QueryRowContext(ctx, `SELECT MAX(seq) FROM feed_events WHERE project = ?`, project).Scan(&maxSeq); err != nil {
		return nil, fmt.Errorf("read feed max seq: %w", err)
	}
	seq := int64(1)
	if maxSeq.Valid {
		seq = maxSeq.Int64 + 1
	}

	if _, err := tx.ExecContext(ctx,
		`INSERT INTO feed_events (project, seq, event_id, content_hash, author, principal_kind, delegation_id, recorded_at, envelope)
		 VALUES (?, ?, ?, ?, ?, '', '', strftime('%Y-%m-%dT%H:%M:%fZ', 'now'), ?)`,
		project, seq, eventID, contentHash, principal, string(envelope),
	); err != nil {
		return nil, fmt.Errorf("insert feed event: %w", err)
	}
	if _, err := tx.ExecContext(ctx,
		`INSERT INTO feed_idempotency (principal, project, idempotency_key, event_id, content_hash)
		 VALUES (?, ?, ?, ?, ?)`,
		principal, project, idempotencyKey, eventID, contentHash,
	); err != nil {
		return nil, fmt.Errorf("insert feed idempotency mapping: %w", err)
	}

	if err := tx.Commit(); err != nil {
		return nil, fmt.Errorf("commit feed append: %w", err)
	}
	return &feed.Receipt{EventID: eventID, Seq: seq, ContentHash: contentHash}, nil
}

func (s *FeedStore) receiptByEventID(ctx context.Context, tx *sql.Tx, eventID string) (*feed.Receipt, error) {
	var seq int64
	var hash string
	if err := tx.QueryRowContext(ctx,
		`SELECT seq, content_hash FROM feed_events WHERE event_id = ?`, eventID,
	).Scan(&seq, &hash); err != nil {
		return nil, fmt.Errorf("read existing feed event %s: %w", eventID, err)
	}
	return &feed.Receipt{EventID: eventID, Seq: seq, ContentHash: hash}, nil
}

func (s *FeedStore) ReadPage(ctx context.Context, project string, after, through int64, limit int32) ([]feed.Event, error) {
	q := `SELECT project, seq, event_id, content_hash, author, principal_kind, delegation_id, recorded_at, envelope
	      FROM feed_events WHERE project = ? AND seq > ? AND seq <= ? ORDER BY seq ASC`
	args := []any{project, after, through}
	if limit > 0 {
		q += " LIMIT ?"
		args = append(args, limit)
	}
	rows, err := s.db.QueryContext(ctx, q, args...)
	if err != nil {
		return nil, fmt.Errorf("read feed page: %w", err)
	}
	defer func() { _ = rows.Close() }()

	var out []feed.Event
	for rows.Next() {
		var e feed.Event
		if err := rows.Scan(&e.Project, &e.Seq, &e.EventID, &e.ContentHash, &e.Author, &e.PrincipalKind, &e.DelegationID, &e.RecordedAt, &e.Envelope); err != nil {
			return nil, fmt.Errorf("scan feed event: %w", err)
		}
		out = append(out, e)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read feed page: %w", err)
	}
	return out, nil
}

func (s *FeedStore) MaxSeq(ctx context.Context, project string) (int64, error) {
	var maxSeq sql.NullInt64
	if err := s.db.QueryRowContext(ctx, `SELECT MAX(seq) FROM feed_events WHERE project = ?`, project).Scan(&maxSeq); err != nil {
		return 0, fmt.Errorf("read feed max seq: %w", err)
	}
	if !maxSeq.Valid {
		return 0, nil
	}
	return maxSeq.Int64, nil
}

func (s *FeedStore) RegisterEvidence(ctx context.Context, principal string, ev feed.Evidence) error {
	// Re-registering the same (evidence_id, version) is a no-op only when the
	// immutable content (project, sha256, content) is identical; otherwise it
	// is a conflict, so a client cannot silently clobber or alias an existing
	// artifact.
	var project, sha256, content string
	err := s.db.QueryRowContext(ctx,
		`SELECT project, sha256, content FROM feed_evidence WHERE evidence_id = ? AND version = ?`,
		ev.EvidenceID, ev.Version,
	).Scan(&project, &sha256, &content)
	switch {
	case err == nil:
		if project != ev.Project || sha256 != ev.SHA256 || content != ev.Content {
			return feed.ErrConflict
		}
		return nil
	case err != sql.ErrNoRows:
		return fmt.Errorf("lookup evidence %s@%s: %w", ev.EvidenceID, ev.Version, err)
	}
	if _, err := s.db.ExecContext(ctx, `
		INSERT INTO feed_evidence (evidence_id, project, version, sha256, selector, author, recorded_at, content)
		VALUES (?, ?, ?, ?, ?, ?, strftime('%Y-%m-%dT%H:%M:%fZ', 'now'), ?)`,
		ev.EvidenceID, ev.Project, ev.Version, ev.SHA256, ev.Selector, principal, ev.Content,
	); err != nil {
		return fmt.Errorf("register evidence: %w", err)
	}
	return nil
}

func (s *FeedStore) ValidateEvidenceRefs(ctx context.Context, project string, refs []*loomv1.EvidenceRef) error {
	for _, r := range refs {
		var evProject, evSHA string
		err := s.db.QueryRowContext(ctx,
			`SELECT project, sha256 FROM feed_evidence WHERE evidence_id = ? AND version = ?`,
			r.EvidenceId, r.Version,
		).Scan(&evProject, &evSHA)
		switch {
		case err == sql.ErrNoRows:
			return fmt.Errorf("evidence %s@%s is not registered", r.EvidenceId, r.Version)
		case err != nil:
			return fmt.Errorf("lookup evidence %s@%s: %w", r.EvidenceId, r.Version, err)
		}
		if evProject != project {
			// A reference from another project is indistinguishable from a
			// missing artifact, so the denial does not disclose the project.
			return fmt.Errorf("evidence %s@%s is not registered", r.EvidenceId, r.Version)
		}
		if r.Sha256 == "" {
			return fmt.Errorf("evidence %s@%s reference requires a sha256 digest", r.EvidenceId, r.Version)
		}
		if r.Sha256 != evSHA {
			return fmt.Errorf("evidence %s@%s digest mismatch", r.EvidenceId, r.Version)
		}
	}
	return nil
}

func (s *FeedStore) RecordAudit(ctx context.Context, principal, project, operation, eventID, outcome, errorCode string) error {
	auditID, err := newAuditID()
	if err != nil {
		return err
	}
	_, err = s.db.ExecContext(ctx, `
		INSERT INTO feed_audit (audit_id, operation, principal, project, event_id, outcome, error_code, recorded_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, strftime('%Y-%m-%dT%H:%M:%fZ', 'now'))`,
		auditID, operation, principal, project, eventID, outcome, errorCode,
	)
	if err != nil {
		return fmt.Errorf("record audit: %w", err)
	}
	return nil
}

func newAuditID() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", fmt.Errorf("generate audit id: %w", err)
	}
	return "aud_" + hex.EncodeToString(b[:]), nil
}

func (s *FeedStore) GrantProjectAccess(ctx context.Context, project, target string, canRead, canAppend, canManage bool) error {
	read, appendv, manage := 0, 0, 0
	if canRead {
		read = 1
	}
	if canAppend {
		appendv = 1
	}
	if canManage {
		manage = 1
	}
	_, err := s.db.ExecContext(ctx, `
		INSERT INTO feed_project_acl (project, principal, can_read, can_append, can_manage)
		VALUES (?, ?, ?, ?, ?)
		ON CONFLICT (project, principal) DO UPDATE SET
			can_read = excluded.can_read,
			can_append = excluded.can_append,
			can_manage = excluded.can_manage`,
		project, target, read, appendv, manage,
	)
	if err != nil {
		return fmt.Errorf("grant project access: %w", err)
	}
	return nil
}

func (s *FeedStore) ProjectAccess(ctx context.Context, principal, project string) (bool, bool, bool, error) {
	var canRead, canAppend, canManage int
	err := s.db.QueryRowContext(ctx,
		`SELECT can_read, can_append, can_manage FROM feed_project_acl WHERE project = ? AND principal = ?`,
		project, principal,
	).Scan(&canRead, &canAppend, &canManage)
	if err == sql.ErrNoRows {
		return false, false, false, nil
	}
	if err != nil {
		return false, false, false, fmt.Errorf("read project access: %w", err)
	}
	return canRead == 1, canAppend == 1, canManage == 1, nil
}

func (s *FeedStore) ProjectACLCount(ctx context.Context, project string) (int, error) {
	var count int
	if err := s.db.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM feed_project_acl WHERE project = ?`, project,
	).Scan(&count); err != nil {
		return 0, fmt.Errorf("count project acl: %w", err)
	}
	return count, nil
}
