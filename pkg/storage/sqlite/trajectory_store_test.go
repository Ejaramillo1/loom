package sqlite

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/teradata-labs/loom/pkg/eventlog"
)

func TestTrajectoryArchive(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "archive.db")
	db, err := sql.Open("sqlite3", path+"?_busy_timeout=5000&_foreign_keys=on")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	schema, err := os.ReadFile("migrations/000016_trajectories.up.sql")
	if err != nil {
		t.Fatal(err)
	}
	if _, err = db.Exec(string(schema)); err != nil {
		t.Fatal(err)
	}
	s := eventlog.NewSQLTrajectoryStore(db, false)
	metadata := eventlog.TrajectoryMetadata{Project: "loom", SourceInstanceID: "be6de982-17da-40d8-aedc-fc205b97eb8a", SourceSessionID: "root", RootSourceSessionID: "root", SourceFormatVersion: 4, SchemaVersion: 1, HeaderJSON: `{"id":"root","version":4,"createdAt":0,"isSeeded":false}`}
	ev := func(seq int, data string) eventlog.TrajectoryEventInput {
		return eventlog.TrajectoryEventInput{EventJSON: fmt.Sprintf(`{"type":"tool/call","seq":%d,"time":1,"data":%s}`, seq, data)}
	}
	appendEvents := func(owner string, events ...eventlog.TrajectoryEventInput) (eventlog.TrajectoryAck, error) {
		return s.AppendBatch(ctx, owner, eventlog.TrajectoryAppend{Metadata: metadata, Events: events})
	}
	a, e := appendEvents("alice", ev(0, `{"arguments":"bad json"}`), ev(1, "null"))
	if e != nil || a.AcceptedCount != 2 || a.Metadata.NextSeq != 2 {
		t.Fatalf("append %+v %v", a, e)
	}
	id := a.Metadata.TraceID
	a, e = appendEvents("alice", ev(1, "null"), ev(2, "{}"))
	if e != nil || a.AcceptedCount != 1 || a.DeduplicatedCount != 1 {
		t.Fatalf("overlap %+v %v", a, e)
	}
	if _, e = appendEvents("alice", ev(2, "true"), ev(3, "{}")); !errors.Is(e, eventlog.ErrTrajectoryConflict) {
		t.Fatalf("conflict %v", e)
	}
	if _, e = appendEvents("alice", ev(4, "{}")); !errors.Is(e, eventlog.ErrTrajectoryGap) {
		t.Fatalf("gap %v", e)
	}
	var wg sync.WaitGroup
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, e := appendEvents("alice", ev(3, "{}")); e != nil {
				t.Error(e)
			}
		}()
	}
	wg.Wait()
	if _, e = s.Get(ctx, "bob", "loom", id); !errors.Is(e, eventlog.ErrTrajectoryNotFound) {
		t.Fatal(e)
	}
	l, e := s.List(ctx, "bob", "loom", "", "", 10)
	if e != nil || len(l.Trajectories) != 0 {
		t.Fatalf("owner isolation %+v %v", l, e)
	}
	p, e := s.ReadPage(ctx, "alice", "loom", id, "", 2)
	if e != nil || len(p.Events) != 2 || !p.HasMore || p.SnapshotHighWatermark != 3 || p.Events[0].EventJSON != ev(0, `{"arguments":"bad json"}`).EventJSON {
		t.Fatalf("page %+v %v", p, e)
	}
	if _, e = s.ReadPage(ctx, "alice", "other", id, p.NextCursor, 2); !errors.Is(e, eventlog.ErrTrajectoryInvalid) {
		t.Fatal(e)
	}
	p, e = s.ReadPage(ctx, "alice", "loom", id, p.NextCursor, 2)
	if e != nil || len(p.Events) != 2 || p.HasMore {
		t.Fatalf("page %+v %v", p, e)
	}
	cursor := p.NextCursor
	p, e = s.ReadPage(ctx, "alice", "loom", id, cursor, 2)
	if e != nil || len(p.Events) != 0 || p.NextCursor != cursor {
		t.Fatalf("poll %+v %v", p, e)
	}
	db.Close()
	db2, e := sql.Open("sqlite3", path)
	if e != nil {
		t.Fatal(e)
	}
	defer db2.Close()
	m, e := eventlog.NewSQLTrajectoryStore(db2, false).Get(ctx, "alice", "loom", id)
	if e != nil || m.NextSeq != 4 {
		t.Fatalf("restart %+v %v", m, e)
	}
}
