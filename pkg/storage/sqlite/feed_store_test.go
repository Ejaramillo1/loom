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
	"fmt"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/structpb"

	loomv1 "github.com/teradata-labs/loom/gen/go/loom/v1"
	"github.com/teradata-labs/loom/pkg/feed"
	"github.com/teradata-labs/loom/pkg/observability"
)

func newFeedEvent(project, eventType string) *loomv1.FeedEvent {
	payload, _ := structpb.NewStruct(map[string]any{"note": "hello"})
	return &loomv1.FeedEvent{
		SchemaVersion:      1,
		PayloadVersion:     1,
		ProjectId:          project,
		EventType:          eventType,
		OccurredAt:         "2026-12-03T00:00:00Z",
		ProducerInstanceId: "test",
		CorrelationId:      "corr-1",
		RunId:              "run-1",
		IsRoot:             true,
		Mode:               "shadow",
		Payload:            payload,
	}
}

// 64-char hex digests for evidence fixtures; RegisterEvidence validates digest
// length and hex encoding.
const (
	testSHA256A = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	testSHA256B = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
)

// grant gives a principal read+append on a project (self-grant, creating the
// project on first use), for test setup.
func grant(t *testing.T, ledger *feed.Ledger, ctx context.Context, principal, project string) {
	t.Helper()
	require.NoError(t, ledger.GrantAccess(ctx, principal, project, principal, true, true))
}

func TestFeedLedger_AppendDedupConflictRead(t *testing.T) {
	db := migratedDB(t)
	ledger := feed.NewLedger(NewFeedStore(db))
	ctx := context.Background()
	const principal = "hilo"
	grant(t, ledger, ctx, principal, "my-ai-journey")
	require.NoError(t, ledger.GrantAccess(ctx, principal, "my-ai-journey", "ari", true, true))

	req := &loomv1.AppendFeedRequest{Event: newFeedEvent("my-ai-journey", "post"), IdempotencyKey: "k1"}

	resp, err := ledger.Append(ctx, principal, req)
	require.NoError(t, err)
	require.True(t, resp.Ok)
	require.False(t, resp.Deduplicated)
	require.Equal(t, principal, resp.EffectivePrincipalId)
	require.Equal(t, "1", resp.Receipt.ProjectSeq)
	firstEventID := resp.Receipt.EventId
	require.NotEmpty(t, firstEventID)

	// Same key + same content -> deduplicated, same event, same sequence.
	resp2, err := ledger.Append(ctx, principal, req)
	require.NoError(t, err)
	require.True(t, resp2.Deduplicated)
	require.Equal(t, firstEventID, resp2.Receipt.EventId)
	require.Equal(t, "1", resp2.Receipt.ProjectSeq)

	// Same key + different content -> conflict.
	changed := newFeedEvent("my-ai-journey", "post")
	changed.Payload, _ = structpb.NewStruct(map[string]any{"note": "changed"})
	_, err = ledger.Append(ctx, principal, &loomv1.AppendFeedRequest{Event: changed, IdempotencyKey: "k1"})
	require.ErrorIs(t, err, feed.ErrConflict)

	// A different principal may reuse the same key (idempotency is scoped to principal).
	resp3, err := ledger.Append(ctx, "ari", &loomv1.AppendFeedRequest{Event: newFeedEvent("my-ai-journey", "post"), IdempotencyKey: "k1"})
	require.NoError(t, err)
	require.False(t, resp3.Deduplicated)
	require.Equal(t, "2", resp3.Receipt.ProjectSeq)

	// Read: ascending sequence order, server-derived author, watermark.
	read, err := ledger.Read(ctx, principal, &loomv1.ReadFeedRequest{Project: "my-ai-journey", Limit: 50})
	require.NoError(t, err)
	require.Len(t, read.Events, 2)
	require.Equal(t, "1", read.Events[0].ProjectSeq)
	require.Equal(t, "2", read.Events[1].ProjectSeq)
	require.Equal(t, "post", read.Events[0].EventType)
	require.Equal(t, principal, read.Events[0].AuthorPrincipalId)
	require.Equal(t, "2", read.SnapshotHighWatermark)

	// Cursor paging: from "1" -> only the second event.
	read2, err := ledger.Read(ctx, principal, &loomv1.ReadFeedRequest{Project: "my-ai-journey", Cursor: "1:2", Limit: 50})
	require.NoError(t, err)
	require.Len(t, read2.Events, 1)
	require.Equal(t, "2", read2.Events[0].ProjectSeq)

	// Invalid cursor -> validation error.
	_, err = ledger.Read(ctx, principal, &loomv1.ReadFeedRequest{Project: "my-ai-journey", Cursor: "not-a-number"})
	require.ErrorIs(t, err, feed.ErrInvalidCursor)
}

func TestFeedLedger_RejectsBodyAuthorAndEmptyFields(t *testing.T) {
	db := migratedDB(t)
	ledger := feed.NewLedger(NewFeedStore(db))
	ctx := context.Background()

	ev := newFeedEvent("p", "post")
	ev.AuthorPrincipalId = "evil"
	_, err := ledger.Append(ctx, "hilo", &loomv1.AppendFeedRequest{Event: ev, IdempotencyKey: "k"})
	require.ErrorIs(t, err, feed.ErrValidation)

	_, err = ledger.Append(ctx, "hilo", &loomv1.AppendFeedRequest{Event: newFeedEvent("", "post"), IdempotencyKey: "k"})
	require.ErrorIs(t, err, feed.ErrValidation)

	_, err = ledger.Append(ctx, "hilo", &loomv1.AppendFeedRequest{Event: newFeedEvent("p", "post")})
	require.ErrorIs(t, err, feed.ErrValidation)
}

func TestFeedContentHash_PayloadKeyOrderInsensitive(t *testing.T) {
	a := newFeedEvent("p", "post")
	a.Payload, _ = structpb.NewStruct(map[string]any{"x": "1", "y": "2"})
	b := newFeedEvent("p", "post")
	b.Payload, _ = structpb.NewStruct(map[string]any{"y": "2", "x": "1"})

	ha, err := feed.ContentHash(a)
	require.NoError(t, err)
	hb, err := feed.ContentHash(b)
	require.NoError(t, err)
	require.Equal(t, ha, hb)
}

func TestFeedLedger_EvidenceACLAndAudit(t *testing.T) {
	db := migratedDB(t)
	ledger := feed.NewLedger(NewFeedStore(db))
	ctx := context.Background()
	const principal = "hilo"
	grant(t, ledger, ctx, principal, "proj-a")
	grant(t, ledger, ctx, principal, "proj-b")

	require.NoError(t, ledger.RegisterEvidence(ctx, principal, feed.Evidence{
		EvidenceID: "evd-1", Project: "proj-a", Version: "1",
		SHA256: testSHA256A, Selector: "root", Content: `{"kind":"fixture"}`,
	}))

	// Append referencing the registered evidence -> ok.
	ev := newFeedEvent("proj-a", "post")
	ev.EvidenceRefs = []*loomv1.EvidenceRef{{EvidenceId: "evd-1", Version: "1", Sha256: testSHA256A}}
	resp, err := ledger.Append(ctx, principal, &loomv1.AppendFeedRequest{Event: ev, IdempotencyKey: "k1"})
	require.NoError(t, err)
	require.Equal(t, "1", resp.Receipt.ProjectSeq)

	// Unregistered evidence -> validation error.
	ev2 := newFeedEvent("proj-a", "post")
	ev2.EvidenceRefs = []*loomv1.EvidenceRef{{EvidenceId: "missing", Version: "1"}}
	_, err = ledger.Append(ctx, principal, &loomv1.AppendFeedRequest{Event: ev2, IdempotencyKey: "k2"})
	require.ErrorIs(t, err, feed.ErrValidation)

	// Cross-project evidence -> ACL violation (validation error).
	ev3 := newFeedEvent("proj-b", "post")
	ev3.EvidenceRefs = []*loomv1.EvidenceRef{{EvidenceId: "evd-1", Version: "1"}}
	_, err = ledger.Append(ctx, principal, &loomv1.AppendFeedRequest{Event: ev3, IdempotencyKey: "k3"})
	require.ErrorIs(t, err, feed.ErrValidation)

	// sha256 mismatch -> validation error.
	ev4 := newFeedEvent("proj-a", "post")
	ev4.EvidenceRefs = []*loomv1.EvidenceRef{{EvidenceId: "evd-1", Version: "1", Sha256: testSHA256B}}
	_, err = ledger.Append(ctx, principal, &loomv1.AppendFeedRequest{Event: ev4, IdempotencyKey: "k4"})
	require.ErrorIs(t, err, feed.ErrValidation)

	// Audit: register_evidence (ok) + append k1 (ok) = 2 ok entries.
	var okCount int
	require.NoError(t, db.QueryRowContext(ctx, `SELECT COUNT(*) FROM feed_audit WHERE outcome = 'ok' AND operation IN ('register_evidence','append')`).Scan(&okCount))
	require.Equal(t, 2, okCount)

	// A same-key, different-content retry is a conflict and is audited.
	changed := newFeedEvent("proj-a", "post")
	changed.Payload, _ = structpb.NewStruct(map[string]any{"note": "changed"})
	_, err = ledger.Append(ctx, principal, &loomv1.AppendFeedRequest{Event: changed, IdempotencyKey: "k1"})
	require.ErrorIs(t, err, feed.ErrConflict)

	var conflictCount int
	require.NoError(t, db.QueryRowContext(ctx, `SELECT COUNT(*) FROM feed_audit WHERE outcome = 'conflict'`).Scan(&conflictCount))
	require.Equal(t, 1, conflictCount)
}

func TestFeedLedger_RegisterEvidenceRequiresAppendRight(t *testing.T) {
	db := migratedDB(t)
	ledger := feed.NewLedger(NewFeedStore(db))
	ctx := context.Background()

	// hilo creates the project and grants ari read-only.
	grant(t, ledger, ctx, "hilo", "proj")
	require.NoError(t, ledger.GrantAccess(ctx, "hilo", "proj", "ari", true, false))

	// ari (read-only) cannot register evidence.
	require.ErrorIs(t, ledger.RegisterEvidence(ctx, "ari", feed.Evidence{
		EvidenceID: "evd-x", Project: "proj", Version: "1", SHA256: testSHA256A, Content: "{}",
	}), feed.ErrForbidden)

	// mallory (unrelated) cannot register evidence either.
	require.ErrorIs(t, ledger.RegisterEvidence(ctx, "mallory", feed.Evidence{
		EvidenceID: "evd-y", Project: "proj", Version: "1", SHA256: testSHA256A, Content: "{}",
	}), feed.ErrForbidden)

	// The registry is unchanged: neither denial wrote a row.
	var n int
	require.NoError(t, db.QueryRowContext(ctx, `SELECT COUNT(*) FROM feed_evidence`).Scan(&n))
	require.Equal(t, 0, n)

	// Denials are audited.
	var denied int
	require.NoError(t, db.QueryRowContext(ctx, `SELECT COUNT(*) FROM feed_audit WHERE operation = 'register_evidence' AND outcome = 'denied'`).Scan(&denied))
	require.Equal(t, 2, denied)

	// The owner still can.
	require.NoError(t, ledger.RegisterEvidence(ctx, "hilo", feed.Evidence{
		EvidenceID: "evd-z", Project: "proj", Version: "1", SHA256: testSHA256A, Content: "{}",
	}))
}

func TestFeedLedger_RegisterEvidenceConflictAndDigestValidation(t *testing.T) {
	db := migratedDB(t)
	ledger := feed.NewLedger(NewFeedStore(db))
	ctx := context.Background()
	grant(t, ledger, ctx, "hilo", "proj")

	ev := feed.Evidence{EvidenceID: "evd-1", Project: "proj", Version: "1", SHA256: testSHA256A, Content: `{"a":1}`}

	// First registration succeeds.
	require.NoError(t, ledger.RegisterEvidence(ctx, "hilo", ev))

	// Identical re-registration is a no-op.
	require.NoError(t, ledger.RegisterEvidence(ctx, "hilo", ev))

	// Same (evidence_id, version) with different content is a conflict.
	changedContent := ev
	changedContent.Content = `{"a":2}`
	require.ErrorIs(t, ledger.RegisterEvidence(ctx, "hilo", changedContent), feed.ErrConflict)

	// Same (evidence_id, version) with a different digest is a conflict.
	changedDigest := ev
	changedDigest.SHA256 = testSHA256B
	require.ErrorIs(t, ledger.RegisterEvidence(ctx, "hilo", changedDigest), feed.ErrConflict)

	// A malformed digest (wrong length) is rejected up front.
	badLen := ev
	badLen.EvidenceID = "evd-2"
	badLen.SHA256 = "abc"
	require.ErrorIs(t, ledger.RegisterEvidence(ctx, "hilo", badLen), feed.ErrValidation)

	// A malformed digest (non-hex) is rejected up front.
	badHex := ev
	badHex.EvidenceID = "evd-3"
	badHex.SHA256 = "zzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzz"
	require.ErrorIs(t, ledger.RegisterEvidence(ctx, "hilo", badHex), feed.ErrValidation)
}

func TestFeedLedger_AppendConcurrentDistinctKeys(t *testing.T) {
	db := migratedDB(t)
	db.SetMaxOpenConns(16)
	ledger := feed.NewLedger(NewFeedStore(db))
	ctx := context.Background()
	grant(t, ledger, ctx, "hilo", "proj")

	const n = 16
	start := make(chan struct{})
	errs := make([]error, n)
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			_, errs[i] = ledger.Append(ctx, "hilo", &loomv1.AppendFeedRequest{
				Event: newFeedEvent("proj", "post"), IdempotencyKey: fmt.Sprintf("key-%d", i),
			})
		}(i)
	}
	close(start)
	wg.Wait()

	for i, err := range errs {
		require.NoErrorf(t, err, "append %d: %v", i, err)
	}
	var count int
	require.NoError(t, db.QueryRowContext(ctx, `SELECT COUNT(*) FROM feed_events WHERE project = 'proj'`).Scan(&count))
	require.Equal(t, n, count)
}

func TestFeedLedger_AppendConcurrentIdenticalRetries(t *testing.T) {
	db := migratedDB(t)
	db.SetMaxOpenConns(16)
	ledger := feed.NewLedger(NewFeedStore(db))
	ctx := context.Background()
	grant(t, ledger, ctx, "hilo", "proj")

	const n = 16
	start := make(chan struct{})
	resps := make([]*loomv1.AppendFeedResponse, n)
	errs := make([]error, n)
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			resps[i], errs[i] = ledger.Append(ctx, "hilo", &loomv1.AppendFeedRequest{
				Event: newFeedEvent("proj", "post"), IdempotencyKey: "same-key",
			})
		}(i)
	}
	close(start)
	wg.Wait()

	for i, err := range errs {
		require.NoErrorf(t, err, "append %d: %v", i, err)
	}
	var count int
	require.NoError(t, db.QueryRowContext(ctx, `SELECT COUNT(*) FROM feed_events WHERE project = 'proj'`).Scan(&count))
	require.Equal(t, 1, count)

	eventID := resps[0].Receipt.EventId
	require.NotEmpty(t, eventID)
	for i := 1; i < n; i++ {
		require.Equal(t, eventID, resps[i].Receipt.EventId)
	}
}

func TestFeedLedger_ReplayStableAcrossSnapshotBoundary(t *testing.T) {
	db := migratedDB(t)
	ledger := feed.NewLedger(NewFeedStore(db))
	ctx := context.Background()
	const principal = "hilo"
	grant(t, ledger, ctx, principal, "proj")

	// Seed events 1..5.
	for i := 0; i < 5; i++ {
		_, err := ledger.Append(ctx, principal, &loomv1.AppendFeedRequest{
			Event: newFeedEvent("proj", "post"), IdempotencyKey: fmt.Sprintf("k%d", i),
		})
		require.NoError(t, err)
	}

	// Page 1: cursor 0, limit 3 -> seq 1..3; has_more (3 < 5).
	p1, err := ledger.Read(ctx, principal, &loomv1.ReadFeedRequest{Project: "proj", Limit: 3})
	require.NoError(t, err)
	require.Len(t, p1.Events, 3)
	require.Equal(t, "3:5", p1.NextCursor)
	require.True(t, p1.HasMore)

	// Page 2: cursor 3 -> seq 4,5; no more within the snapshot.
	p2, err := ledger.Read(ctx, principal, &loomv1.ReadFeedRequest{Project: "proj", Cursor: "3:5", Limit: 3})
	require.NoError(t, err)
	require.Len(t, p2.Events, 2)
	require.Equal(t, "5:5", p2.NextCursor)
	require.False(t, p2.HasMore)

	// Empty refresh: cursor 5 -> no events, but the cursor is PRESERVED.
	empty, err := ledger.Read(ctx, principal, &loomv1.ReadFeedRequest{Project: "proj", Cursor: "5:5", Limit: 3})
	require.NoError(t, err)
	require.Len(t, empty.Events, 0)
	require.Equal(t, "5:5", empty.NextCursor)

	// Event 6 arrives after the replay through 5.
	_, err = ledger.Append(ctx, principal, &loomv1.AppendFeedRequest{
		Event: newFeedEvent("proj", "post"), IdempotencyKey: "k5",
	})
	require.NoError(t, err)

	// Next refresh: cursor 5 -> seq 6 appears exactly once.
	p3, err := ledger.Read(ctx, principal, &loomv1.ReadFeedRequest{Project: "proj", Cursor: "5:5", Limit: 3})
	require.NoError(t, err)
	require.Len(t, p3.Events, 1)
	require.Equal(t, "6", p3.Events[0].ProjectSeq)
	require.Equal(t, "6:6", p3.NextCursor)
}

func TestFeedLedger_ReplayBoundaryCarriedAcrossPages(t *testing.T) {
	db := migratedDB(t)
	ledger := feed.NewLedger(NewFeedStore(db))
	ctx := context.Background()
	const principal = "hilo"
	grant(t, ledger, ctx, principal, "proj")

	// Seed 1..5.
	for i := 0; i < 5; i++ {
		_, err := ledger.Append(ctx, principal, &loomv1.AppendFeedRequest{
			Event: newFeedEvent("proj", "post"), IdempotencyKey: fmt.Sprintf("k%d", i),
		})
		require.NoError(t, err)
	}

	// Page 1 establishes the snapshot (1..5), returns 1..3.
	p1, err := ledger.Read(ctx, principal, &loomv1.ReadFeedRequest{Project: "proj", Limit: 3})
	require.NoError(t, err)
	require.Len(t, p1.Events, 3)
	require.Equal(t, "3:5", p1.NextCursor)

	// Event 6 commits BETWEEN page 1 and page 2.
	_, err = ledger.Append(ctx, principal, &loomv1.AppendFeedRequest{
		Event: newFeedEvent("proj", "post"), IdempotencyKey: "k5",
	})
	require.NoError(t, err)

	// Page 2 carries the SAME snapshot (5), so it returns 4,5 — not 6.
	p2, err := ledger.Read(ctx, principal, &loomv1.ReadFeedRequest{Project: "proj", Cursor: "3:5", Limit: 3})
	require.NoError(t, err)
	require.Len(t, p2.Events, 2)
	require.Equal(t, "4", p2.Events[0].ProjectSeq)
	require.Equal(t, "5", p2.Events[1].ProjectSeq)
	require.Equal(t, "5:5", p2.NextCursor)

	// Re-reading from the returned cursor advances to a fresh snapshot and
	// surfaces event 6 exactly once — no duplicate of 4,5.
	p3, err := ledger.Read(ctx, principal, &loomv1.ReadFeedRequest{Project: "proj", Cursor: "5:5", Limit: 3})
	require.NoError(t, err)
	require.Len(t, p3.Events, 1)
	require.Equal(t, "6", p3.Events[0].ProjectSeq)
	require.Equal(t, "6:6", p3.NextCursor)
}

func TestFeedLedger_Authorization(t *testing.T) {
	db := migratedDB(t)
	ledger := feed.NewLedger(NewFeedStore(db))
	ctx := context.Background()

	// hilo creates the project (self-grant) and appends.
	grant(t, ledger, ctx, "hilo", "proj")
	_, err := ledger.Append(ctx, "hilo", &loomv1.AppendFeedRequest{
		Event: newFeedEvent("proj", "post"), IdempotencyKey: "k1",
	})
	require.NoError(t, err)

	// ari has no rights: read and append are both denied.
	_, err = ledger.Read(ctx, "ari", &loomv1.ReadFeedRequest{Project: "proj", Limit: 10})
	require.ErrorIs(t, err, feed.ErrForbidden)
	_, err = ledger.Append(ctx, "ari", &loomv1.AppendFeedRequest{
		Event: newFeedEvent("proj", "post"), IdempotencyKey: "k2",
	})
	require.ErrorIs(t, err, feed.ErrForbidden)

	// hilo grants ari read-only.
	require.NoError(t, ledger.GrantAccess(ctx, "hilo", "proj", "ari", true, false))

	// ari can read but not append.
	read, err := ledger.Read(ctx, "ari", &loomv1.ReadFeedRequest{Project: "proj", Limit: 10})
	require.NoError(t, err)
	require.Len(t, read.Events, 1)
	_, err = ledger.Append(ctx, "ari", &loomv1.AppendFeedRequest{
		Event: newFeedEvent("proj", "post"), IdempotencyKey: "k3",
	})
	require.ErrorIs(t, err, feed.ErrForbidden)

	// ari (read-only) cannot grant others.
	require.ErrorIs(t, ledger.GrantAccess(ctx, "ari", "proj", "mallory", true, true), feed.ErrForbidden)
}

func TestFeedLedger_GrantAccessOwnerCannotSelfGrant(t *testing.T) {
	db := migratedDB(t)
	store := NewFeedStore(db)
	ledger := feed.NewLedger(store)
	ctx := context.Background()

	// hilo creates the project and becomes its owner.
	grant(t, ledger, ctx, "hilo", "proj")

	// An owner granting to themselves must be refused, not silently wipe their
	// own can_manage (which would leave the project with no manager).
	require.ErrorIs(t, ledger.GrantAccess(ctx, "hilo", "proj", "hilo", true, true), feed.ErrValidation)

	// The owner's own rights are untouched: read, append and manage all remain.
	canRead, canAppend, canManage, err := store.ProjectAccess(ctx, "hilo", "proj")
	require.NoError(t, err)
	require.True(t, canRead)
	require.True(t, canAppend)
	require.True(t, canManage)

	// And manage still works: hilo can still grant ari.
	require.NoError(t, ledger.GrantAccess(ctx, "hilo", "proj", "ari", true, true))
}

// injectAppendStore wraps a feed.Store and runs inject once during ReadPage,
// simulating an event that commits between the snapshot capture (MaxSeq) and
// the page read.
type injectAppendStore struct {
	feed.Store
	inject func()
}

func (s *injectAppendStore) ReadPage(ctx context.Context, project string, after, through int64, limit int32) ([]feed.Event, error) {
	if s.inject != nil {
		s.inject()
		s.inject = nil
	}
	return s.Store.ReadPage(ctx, project, after, through, limit)
}

func TestFeedLedger_InsertDuringReadExcludedFromPage(t *testing.T) {
	db := migratedDB(t)
	real := NewFeedStore(db)
	store := &injectAppendStore{Store: real}
	ledger := feed.NewLedger(store)
	ctx := context.Background()
	const principal = "hilo"
	grant(t, ledger, ctx, principal, "proj")

	for i := 0; i < 5; i++ {
		_, err := ledger.Append(ctx, principal, &loomv1.AppendFeedRequest{
			Event: newFeedEvent("proj", "post"), IdempotencyKey: fmt.Sprintf("k%d", i),
		})
		require.NoError(t, err)
	}

	// Inject an append during the first ReadPage: after MaxSeq captured the
	// snapshot (5), before the page is read. It must be excluded from this page.
	store.inject = func() {
		_, err := ledger.Append(ctx, principal, &loomv1.AppendFeedRequest{
			Event: newFeedEvent("proj", "post"), IdempotencyKey: "k5",
		})
		require.NoError(t, err)
	}

	p1, err := ledger.Read(ctx, principal, &loomv1.ReadFeedRequest{Project: "proj", Limit: 3})
	require.NoError(t, err)
	require.Len(t, p1.Events, 3)
	for _, e := range p1.Events {
		require.NotEqual(t, "6", e.ProjectSeq)
	}
	require.Equal(t, "3:5", p1.NextCursor)

	// Page 2 (same snapshot) returns 4,5 only.
	p2, err := ledger.Read(ctx, principal, &loomv1.ReadFeedRequest{Project: "proj", Cursor: "3:5", Limit: 3})
	require.NoError(t, err)
	require.Len(t, p2.Events, 2)
	require.Equal(t, "4", p2.Events[0].ProjectSeq)
	require.Equal(t, "5", p2.Events[1].ProjectSeq)

	// Next refresh surfaces 6 exactly once.
	p3, err := ledger.Read(ctx, principal, &loomv1.ReadFeedRequest{Project: "proj", Cursor: "5:5", Limit: 3})
	require.NoError(t, err)
	require.Len(t, p3.Events, 1)
	require.Equal(t, "6", p3.Events[0].ProjectSeq)
}

func TestFeedUpgrade_ACLMigrationAppliesOnExistingDB(t *testing.T) {
	db := migratedDB(t) // fully migrated (000016)

	mig, err := NewMigrator(db, observability.NewNoOpTracer())
	require.NoError(t, err)

	// Simulate a DB created by the previous commit: roll back 000016 (the ACL).
	require.NoError(t, mig.MigrateDown(context.Background(), 1))
	v, err := mig.CurrentVersion(context.Background())
	require.NoError(t, err)
	require.Equal(t, 15, v)

	// The ACL table is gone at the old version.
	var n int
	require.Error(t, db.QueryRow(`SELECT COUNT(*) FROM feed_project_acl`).Scan(&n))

	// Upgrading applies 000016, bringing the ACL table back.
	require.NoError(t, mig.MigrateUp(context.Background()))
	v, err = mig.CurrentVersion(context.Background())
	require.NoError(t, err)
	require.Equal(t, 16, v)

	// And the ACL works end-to-end after the upgrade.
	ledger := feed.NewLedger(NewFeedStore(db))
	ctx := context.Background()
	require.NoError(t, ledger.GrantAccess(ctx, "hilo", "proj", "hilo", true, true))
	_, err = ledger.Append(ctx, "hilo", &loomv1.AppendFeedRequest{
		Event: newFeedEvent("proj", "post"), IdempotencyKey: "k1",
	})
	require.NoError(t, err)
}
