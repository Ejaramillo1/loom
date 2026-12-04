package server

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"github.com/grpc-ecosystem/grpc-gateway/v2/runtime"
	"github.com/stretchr/testify/require"
	loomv1 "github.com/teradata-labs/loom/gen/go/loom/v1"
	"github.com/teradata-labs/loom/pkg/eventlog"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/encoding/protojson"
)

func TestTrajectoryGatewayAuthorizationAndRetry(t *testing.T) {
	db, err := sql.Open("sqlite3", filepath.Join(t.TempDir(), "trajectory.db"))
	require.NoError(t, err)
	defer db.Close()
	migration, err := os.ReadFile("../storage/sqlite/migrations/000016_trajectories.up.sql")
	require.NoError(t, err)
	_, err = db.Exec(string(migration))
	require.NoError(t, err)
	secret := []byte("synthetic-trajectory-test-secret")
	auth := testHS256Authenticator(t, secret)
	s, err := NewTrajectoryService(eventlog.NewSQLTrajectoryStore(db, false), auth, `{"user-123":["loom"],"bob":["loom"]}`)
	require.NoError(t, err)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	gs := grpc.NewServer()
	loomv1.RegisterTrajectoryServiceServer(gs, s)
	go gs.Serve(listener)
	defer gs.Stop()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	mux := runtime.NewServeMux(runtime.WithMarshalerOption(runtime.MIMEWildcard, &runtime.JSONPb{MarshalOptions: protojson.MarshalOptions{EmitUnpopulated: true}}))
	require.NoError(t, loomv1.RegisterTrajectoryServiceHandlerFromEndpoint(ctx, mux, listener.Addr().String(), []grpc.DialOption{grpc.WithTransportCredentials(insecure.NewCredentials())}))
	alice := mintHS256(t, secret, validClaims())
	bc := validClaims()
	bc["sub"] = "bob"
	bob := mintHS256(t, secret, bc)
	payload := `{"metadata":{"project":"loom","sourceInstanceId":"be6de982-17da-40d8-aedc-fc205b97eb8a","sourceSessionId":"s","rootSourceSessionId":"s","sourceFormatVersion":4,"schemaVersion":1,"headerJson":"{\"id\":\"s\",\"version\":4,\"createdAt\":1,\"isSeeded\":false}","inheritedEventCount":"0"},"events":[{"eventJson":"{\"type\":\"turn/start\",\"seq\":0,\"time\":1,\"data\":{}}"}]}`
	call := func(method, path, token, body string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(method, path, bytes.NewBufferString(body))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("X-User-ID", "user-123")
		if token != "" {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, req)
		return w
	}
	appendPath := "/v1/projects/loom/trajectories:append"
	require.Equal(t, http.StatusUnauthorized, call("POST", appendPath, "", payload).Code)
	require.Equal(t, http.StatusForbidden, call("GET", "/v1/projects/other/trajectories", alice, "").Code)
	w := call("POST", appendPath, alice, payload)
	require.Equal(t, 200, w.Code, w.Body.String())
	var ack eventlog.TrajectoryAck
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &ack))
	require.Equal(t, int64(1), ack.Metadata.NextSeq)
	require.Equal(t, 1, ack.AcceptedCount)
	w = call("POST", appendPath, alice, payload)
	require.Equal(t, 200, w.Code, w.Body.String())
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &ack))
	require.Equal(t, 1, ack.DeduplicatedCount)
	path := "/v1/projects/loom/trajectories/" + ack.Metadata.TraceID + "/events"
	require.Equal(t, http.StatusNotFound, call("GET", path, bob, "").Code)
	w = call("GET", path, alice, "")
	require.Equal(t, 200, w.Code, w.Body.String())
	var page eventlog.TrajectoryPage
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &page))
	require.Len(t, page.Events, 1)
	require.Equal(t, int64(0), page.Events[0].SourceSeq)
	if moduleDir := os.Getenv("DSH_RUNTIME_MODULE_DIR"); moduleDir != "" {
		httpServer := httptest.NewServer(mux)
		defer httpServer.Close()
		cmd := exec.Command("node", "../../integrations/dsh-trajectory/runtime-smoke.mjs")
		cmd.Env = append(os.Environ(), "DSH_RUNTIME_GATEWAY="+httpServer.URL, "DSH_RUNTIME_TOKEN="+alice)
		output, e := cmd.CombinedOutput()
		require.NoError(t, e, string(output))
		t.Log(string(output))
		roots, e := s.store.List(ctx, "user-123", "loom", "", "", 100)
		require.NoError(t, e)
		var rootID string
		for _, m := range roots.Trajectories {
			if m.SourceSessionID == "runtime-root" {
				rootID = m.TraceID
			}
		}
		require.NotEmpty(t, rootID)
		children, e := s.store.List(ctx, "user-123", "loom", rootID, "", 100)
		require.NoError(t, e)
		require.Len(t, children.Trajectories, 2)
		recorded, e := s.store.ReadPage(ctx, "user-123", "loom", rootID, "", 100)
		require.NoError(t, e)
		require.Len(t, recorded.Events, 7)
		require.Contains(t, recorded.Events[3].EventJSON, "input-marker")
		require.Contains(t, recorded.Events[4].EventJSON, "output-marker")
	}

}
