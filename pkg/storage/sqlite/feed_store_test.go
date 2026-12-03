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
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/structpb"

	loomv1 "github.com/teradata-labs/loom/gen/go/loom/v1"
	"github.com/teradata-labs/loom/pkg/feed"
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

func TestFeedLedger_AppendDedupConflictRead(t *testing.T) {
	db := migratedDB(t)
	ledger := feed.NewLedger(NewFeedStore(db))
	ctx := context.Background()
	const principal = "hilo"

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
	read, err := ledger.Read(ctx, &loomv1.ReadFeedRequest{Project: "my-ai-journey", Limit: 50})
	require.NoError(t, err)
	require.Len(t, read.Events, 2)
	require.Equal(t, "1", read.Events[0].ProjectSeq)
	require.Equal(t, "2", read.Events[1].ProjectSeq)
	require.Equal(t, "post", read.Events[0].EventType)
	require.Equal(t, principal, read.Events[0].AuthorPrincipalId)
	require.Equal(t, "2", read.SnapshotHighWatermark)

	// Cursor paging: from "1" -> only the second event.
	read2, err := ledger.Read(ctx, &loomv1.ReadFeedRequest{Project: "my-ai-journey", Cursor: "1", Limit: 50})
	require.NoError(t, err)
	require.Len(t, read2.Events, 1)
	require.Equal(t, "2", read2.Events[0].ProjectSeq)

	// Invalid cursor -> validation error.
	_, err = ledger.Read(ctx, &loomv1.ReadFeedRequest{Project: "my-ai-journey", Cursor: "not-a-number"})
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

	require.NoError(t, ledger.RegisterEvidence(ctx, principal, feed.Evidence{
		EvidenceID: "evd-1", Project: "proj-a", Version: "1",
		SHA256: "abc123", Selector: "root", Content: `{"kind":"fixture"}`,
	}))

	// Append referencing the registered evidence -> ok.
	ev := newFeedEvent("proj-a", "post")
	ev.EvidenceRefs = []*loomv1.EvidenceRef{{EvidenceId: "evd-1", Version: "1", Sha256: "abc123"}}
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
	ev4.EvidenceRefs = []*loomv1.EvidenceRef{{EvidenceId: "evd-1", Version: "1", Sha256: "wrong"}}
	_, err = ledger.Append(ctx, principal, &loomv1.AppendFeedRequest{Event: ev4, IdempotencyKey: "k4"})
	require.ErrorIs(t, err, feed.ErrValidation)

	// Audit: register_evidence (ok) + append k1 (ok) = 2 ok entries.
	var okCount int
	require.NoError(t, db.QueryRowContext(ctx, `SELECT COUNT(*) FROM feed_audit WHERE outcome = 'ok'`).Scan(&okCount))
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
