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

// Package feed defines the durable, append-only project event log that powers
// the human-agent collaboration feed. It is a leaf package (only the generated
// proto and the standard library), mirroring pkg/eventlog and pkg/task, so
// storage backends can implement Store without pulling in heavier packages.
package feed

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"

	"google.golang.org/protobuf/encoding/protojson"

	loomv1 "github.com/teradata-labs/loom/gen/go/loom/v1"
)

// ErrConflict is returned when a same-key append carries different content.
var ErrConflict = errors.New("feed append conflict: same idempotency key, different content")

// ErrInvalidCursor is returned when a read cursor is not a valid sequence.
var ErrInvalidCursor = errors.New("feed cursor invalid")

// ErrValidation marks a caller-supplied argument error (as opposed to a
// storage failure or a same-key conflict).
var ErrValidation = errors.New("feed validation error")

// ErrForbidden marks an access-control failure: the authenticated principal
// does not hold the required read or append right on the project.
var ErrForbidden = errors.New("feed access denied")

// Event is one committed feed event in storage shape.
type Event struct {
	Project       string
	Seq           int64
	EventID       string
	ContentHash   string
	Author        string
	PrincipalKind string
	DelegationID  string
	RecordedAt    string
	Envelope      []byte // protojson of the full committed event
}

// Receipt is the commit acknowledgment for one append.
type Receipt struct {
	EventID      string
	Seq          int64
	ContentHash  string
	Deduplicated bool
}

// Evidence is one registered artifact (project-scoped). The author is
// server-derived; Content is a JSON payload.
type Evidence struct {
	EvidenceID string
	Project    string
	Version    string
	SHA256     string
	Selector   string
	Author     string
	RecordedAt string
	Content    string
}

// Store is the persistence boundary for the feed ledger. A storage backend
// implements it once its feed migration has run.
type Store interface {
	// Append atomically commits an event: it resolves idempotency and assigns
	// the next per-project sequence in a single transaction. A same-key,
	// same-hash retry returns the existing receipt with Deduplicated=true; a
	// same-key, different-hash append returns ErrConflict.
	Append(ctx context.Context, principal, project, eventID, contentHash, idempotencyKey string, envelope []byte) (*Receipt, error)

	// ReadPage returns committed events for a project with after < seq <= through,
	// ordered by seq ascending, up to limit rows (limit <= 0 means no bound).
	// `through` is the snapshot boundary: events committed after it are not in
	// this page.
	ReadPage(ctx context.Context, project string, after, through int64, limit int32) ([]Event, error)

	// MaxSeq returns the highest committed sequence for a project (0 if none).
	MaxSeq(ctx context.Context, project string) (int64, error)

	// RegisterEvidence durably records an artifact in the project-scoped
	// registry. Re-registering the same (evidence_id, version) is a no-op.
	RegisterEvidence(ctx context.Context, principal string, ev Evidence) error

	// ValidateEvidenceRefs checks that every referenced artifact is registered
	// in the same project and that its sha256 matches.
	ValidateEvidenceRefs(ctx context.Context, project string, refs []*loomv1.EvidenceRef) error

	// RecordAudit appends one operation-log entry (best-effort; never fails
	// the operation it describes).
	RecordAudit(ctx context.Context, principal, project, operation, eventID, outcome, errorCode string) error

	// GrantProjectAccess upserts the read/append/manage rights of a principal
	// on a project. Authorization (who may grant) is enforced by the Ledger.
	GrantProjectAccess(ctx context.Context, project, target string, canRead, canAppend, canManage bool) error

	// ProjectAccess returns the caller's rights on a project (all false when
	// no row exists). canManage is the owner/grant right, distinct from
	// canAppend.
	ProjectAccess(ctx context.Context, principal, project string) (canRead, canAppend, canManage bool, err error)

	// ProjectACLCount returns how many principals hold rights on a project
	// (0 means the project is new and the next grant creates it).
	ProjectACLCount(ctx context.Context, project string) (int, error)
}

// Ledger is the feed business logic over a Store.
type Ledger struct {
	store Store
}

// NewLedger builds a Ledger over the given store.
func NewLedger(store Store) *Ledger {
	return &Ledger{store: store}
}

// RegisterEvidence records an artifact in the project-scoped registry. The
// author is server-derived from principal, never taken from the caller. Only a
// principal who can append to the project may register artifacts for it.
func (l *Ledger) RegisterEvidence(ctx context.Context, principal string, ev Evidence) error {
	if ev.EvidenceID == "" || ev.Project == "" || ev.Version == "" || ev.SHA256 == "" {
		return fmt.Errorf("%w: evidence_id, project, version and sha256 are required", ErrValidation)
	}
	if len(ev.SHA256) != 64 {
		return fmt.Errorf("%w: sha256 must be a 64-character hex digest", ErrValidation)
	}
	if _, err := hex.DecodeString(ev.SHA256); err != nil {
		return fmt.Errorf("%w: sha256 must be a 64-character hex digest", ErrValidation)
	}
	_, canAppend, _, err := l.store.ProjectAccess(ctx, principal, ev.Project)
	if err != nil {
		return err
	}
	if !canAppend {
		_ = l.store.RecordAudit(ctx, principal, ev.Project, "register_evidence", ev.EvidenceID, "denied", "forbidden")
		return ErrForbidden
	}
	ev.Author = principal
	if err := l.store.RegisterEvidence(ctx, principal, ev); err != nil {
		return err
	}
	_ = l.store.RecordAudit(ctx, principal, ev.Project, "register_evidence", ev.EvidenceID, "ok", "")
	return nil
}

// GrantAccess grants read/append rights on a project to target. The caller
// must already hold append rights on the project, or be creating it (no ACL
// rows yet, in which case the caller becomes the first owner).
func (l *Ledger) GrantAccess(ctx context.Context, principal, project, target string, canRead, canAppend bool) error {
	if project == "" || target == "" {
		return fmt.Errorf("%w: project and principal are required", ErrValidation)
	}
	_, _, canManage, err := l.store.ProjectAccess(ctx, principal, project)
	if err != nil {
		return err
	}
	if !canManage {
		// New project (no ACL rows): the first grant creates it and makes the
		// caller its owner. The first grant must be the caller self-granting.
		count, err := l.store.ProjectACLCount(ctx, project)
		if err != nil {
			return err
		}
		if count > 0 || target != principal {
			return ErrForbidden
		}
		if err := l.store.GrantProjectAccess(ctx, project, principal, true, true, true); err != nil {
			return err
		}
		_ = l.store.RecordAudit(ctx, principal, project, "grant_access", principal, "ok", "")
		return nil
	}
	// Owner: grant/revoke the target's read/append rights (never manage).
	// Refuse a self-grant: the owner already holds read, append and manage, and
	// granting to themselves would overwrite their own row with canManage=false,
	// leaving the project with no manager and no recovery path.
	if target == principal {
		return fmt.Errorf("%w: an owner cannot grant access to themselves", ErrValidation)
	}
	if err := l.store.GrantProjectAccess(ctx, project, target, canRead, canAppend, false); err != nil {
		return err
	}
	_ = l.store.RecordAudit(ctx, principal, project, "grant_access", target, "ok", "")
	return nil
}

// ContentHash returns the canonical sha256 of an event's client-supplied
// fields. Server-assigned fields are excluded, and the JSON is key-sorted, so
// a retry hashes identically regardless of field or payload-key ordering.
func ContentHash(event *loomv1.FeedEvent) (string, error) {
	refs := make([]map[string]string, 0, len(event.EvidenceRefs))
	for _, r := range event.EvidenceRefs {
		refs = append(refs, map[string]string{
			"evidence_id": r.EvidenceId,
			"version":     r.Version,
			"sha256":      r.Sha256,
			"selector":    r.Selector,
		})
	}
	sort.Slice(refs, func(i, j int) bool {
		ai, _ := json.Marshal(refs[i])
		aj, _ := json.Marshal(refs[j])
		return string(ai) < string(aj)
	})

	related := append([]string(nil), event.RelatedEventIds...)
	sort.Strings(related)

	canonical := map[string]any{
		"schema_version":       event.SchemaVersion,
		"payload_version":      event.PayloadVersion,
		"project_id":           event.ProjectId,
		"event_type":           event.EventType,
		"occurred_at":          event.OccurredAt,
		"producer_instance_id": event.ProducerInstanceId,
		"correlation_id":       event.CorrelationId,
		"run_id":               event.RunId,
		"parent_event_id":      event.ParentEventId,
		"is_root":              event.IsRoot,
		"related_event_ids":    related,
		"action_id":            event.ActionId,
		"target_revision":      event.TargetRevision,
		"evidence_refs":        refs,
		"supersedes_event_id":  event.SupersedesEventId,
		"mode":                 event.Mode,
	}
	if event.Payload != nil {
		canonical["payload"] = event.Payload.AsMap()
	}
	raw, err := json.Marshal(canonical)
	if err != nil {
		return "", fmt.Errorf("canonicalize event for content hash: %w", err)
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:]), nil
}

// NewEventID returns a server-assigned event id (evt_ + 32 hex chars).
func NewEventID() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", fmt.Errorf("generate event id: %w", err)
	}
	return "evt_" + hex.EncodeToString(b[:]), nil
}

// DecodeCursor parses an opaque cursor "<last_seq>:<snapshot_watermark>" back
// into its two parts. "" means start (0, 0). Carrying the snapshot boundary in
// the cursor lets a replay page over a fixed snapshot.
func DecodeCursor(cursor string) (lastSeq, snapshot int64, err error) {
	if cursor == "" {
		return 0, 0, nil
	}
	lastStr, snapStr, ok := strings.Cut(cursor, ":")
	if !ok {
		return 0, 0, ErrInvalidCursor
	}
	lastSeq, err = strconv.ParseInt(lastStr, 10, 64)
	if err != nil || lastSeq < 0 {
		return 0, 0, ErrInvalidCursor
	}
	snapshot, err = strconv.ParseInt(snapStr, 10, 64)
	if err != nil || snapshot < 0 || lastSeq > snapshot {
		return 0, 0, ErrInvalidCursor
	}
	return lastSeq, snapshot, nil
}

// EncodeCursor renders (last_seq, snapshot_watermark) as an opaque cursor.
func EncodeCursor(lastSeq, snapshot int64) string {
	if snapshot <= 0 {
		return ""
	}
	return strconv.FormatInt(lastSeq, 10) + ":" + strconv.FormatInt(snapshot, 10)
}

// Append validates and commits one event. The author is server-derived from
// principal and never read from the event body.
func (l *Ledger) Append(ctx context.Context, principal string, req *loomv1.AppendFeedRequest) (*loomv1.AppendFeedResponse, error) {
	if req == nil || req.Event == nil {
		return nil, fmt.Errorf("%w: event is required", ErrValidation)
	}
	ev := req.Event
	if ev.ProjectId == "" {
		return nil, fmt.Errorf("%w: event.project_id is required", ErrValidation)
	}
	if ev.EventType == "" {
		return nil, fmt.Errorf("%w: event.event_type is required", ErrValidation)
	}
	if req.IdempotencyKey == "" {
		return nil, fmt.Errorf("%w: idempotency_key is required", ErrValidation)
	}
	if ev.AuthorPrincipalId != "" || ev.PrincipalKind != "" || ev.DelegationId != "" {
		return nil, fmt.Errorf("%w: author fields are server-assigned and must be empty", ErrValidation)
	}

	// Access control: the principal must hold append rights on the project.
	_, canAppend, _, err := l.store.ProjectAccess(ctx, principal, ev.ProjectId)
	if err != nil {
		return nil, err
	}
	if !canAppend {
		return nil, ErrForbidden
	}

	hash, err := ContentHash(ev)
	if err != nil {
		return nil, err
	}
	if len(ev.EvidenceRefs) > 0 {
		if err := l.store.ValidateEvidenceRefs(ctx, ev.ProjectId, ev.EvidenceRefs); err != nil {
			return nil, fmt.Errorf("%w: %v", ErrValidation, err)
		}
	}
	eventID, err := NewEventID()
	if err != nil {
		return nil, err
	}
	ev.EventId = eventID
	envelope, err := protojson.Marshal(ev)
	if err != nil {
		return nil, fmt.Errorf("marshal event envelope: %w", err)
	}

	receipt, err := l.store.Append(ctx, principal, ev.ProjectId, eventID, hash, req.IdempotencyKey, envelope)
	if err != nil {
		outcome, code := "error", err.Error()
		if errors.Is(err, ErrConflict) {
			outcome = "conflict"
		}
		_ = l.store.RecordAudit(ctx, principal, ev.ProjectId, "append", "", outcome, code)
		return nil, err
	}
	_ = l.store.RecordAudit(ctx, principal, ev.ProjectId, "append", receipt.EventID, "ok", "")
	return &loomv1.AppendFeedResponse{
		Ok:                   true,
		Deduplicated:         receipt.Deduplicated,
		EffectivePrincipalId: principal,
		Receipt: &loomv1.FeedReceipt{
			EventId:         receipt.EventID,
			ProjectSeq:      strconv.FormatInt(receipt.Seq, 10),
			ContentHash:     receipt.ContentHash,
			RecordingStatus: "persisted",
		},
	}, nil
}

// Read returns one page of a project's committed events in sequence order.
func (l *Ledger) Read(ctx context.Context, principal string, req *loomv1.ReadFeedRequest) (*loomv1.ReadFeedResponse, error) {
	if req == nil || req.Project == "" {
		return nil, fmt.Errorf("%w: project is required", ErrValidation)
	}
	// Access control: the principal must hold read rights on the project.
	canRead, _, _, err := l.store.ProjectAccess(ctx, principal, req.Project)
	if err != nil {
		return nil, err
	}
	if !canRead {
		return nil, ErrForbidden
	}
	after, snapshot, err := DecodeCursor(req.Cursor)
	if err != nil {
		return nil, err
	}
	limit := req.Limit
	if limit <= 0 {
		limit = 50
	}
	if limit > 100 {
		limit = 100
	}

	// Snapshot boundary: capture a fresh high-water mark only when starting
	// (empty cursor) or when the previous snapshot was fully consumed
	// (after == snapshot). Otherwise the boundary carried in the cursor is
	// preserved across pages, so an event committed mid-replay appears on the
	// next refresh, never inside the in-flight replay.
	if after == snapshot {
		snapshot, err = l.store.MaxSeq(ctx, req.Project)
		if err != nil {
			return nil, err
		}
	}
	events, err := l.store.ReadPage(ctx, req.Project, after, snapshot, limit)
	if err != nil {
		return nil, err
	}

	out := make([]*loomv1.FeedEvent, 0, len(events))
	lastSeq := after
	for _, e := range events {
		var ev loomv1.FeedEvent
		if err := protojson.Unmarshal(e.Envelope, &ev); err != nil {
			return nil, fmt.Errorf("decode committed event %s: %w", e.EventID, err)
		}
		ev.ProjectSeq = strconv.FormatInt(e.Seq, 10)
		ev.RecordedAt = e.RecordedAt
		ev.ContentHash = e.ContentHash
		ev.AuthorPrincipalId = e.Author
		ev.PrincipalKind = e.PrincipalKind
		ev.DelegationId = e.DelegationID
		out = append(out, &ev)
		lastSeq = e.Seq
	}

	// Carry both the last-seen sequence and the snapshot boundary through
	// pagination and across an empty refresh.
	nextCursor := EncodeCursor(lastSeq, snapshot)
	hasMore := int64(len(events)) == int64(limit) && lastSeq < snapshot

	var firstSeq, lastSeqStr string
	if len(out) > 0 {
		firstSeq = out[0].ProjectSeq
		lastSeqStr = out[len(out)-1].ProjectSeq
	}

	return &loomv1.ReadFeedResponse{
		Ok:                    true,
		ProjectId:             req.Project,
		Events:                out,
		NextCursor:            nextCursor,
		HasMore:               hasMore,
		SnapshotHighWatermark: strconv.FormatInt(snapshot, 10),
		Coverage: &loomv1.FeedCoverage{
			Contiguous: true,
			FirstSeq:   firstSeq,
			LastSeq:    lastSeqStr,
			EventCount: int64(len(out)),
		},
	}, nil
}
