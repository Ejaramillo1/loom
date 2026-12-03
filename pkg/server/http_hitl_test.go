// Copyright © 2026 Teradata Corporation - All Rights Reserved.
package server

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/teradata-labs/loom/pkg/shuttle"
	"github.com/teradata-labs/loom/pkg/storage/postgres"
)

const hitlTestToken = "test-hitl-operator-token-at-least-32-bytes"

func newHITLTestStore(t *testing.T, kind string, expires time.Time) shuttle.HumanRequestStore {
	t.Helper()
	store := shuttle.NewInMemoryHumanRequestStore()
	if err := store.Store(context.Background(), &shuttle.HumanRequest{
		ID: "req-1", AgentID: "test-agent", SessionID: "s1",
		RequestType: kind, Status: "pending", ExpiresAt: expires,
	}); err != nil {
		t.Fatal(err)
	}
	return store
}

func hitlHTTPCall(srv *HTTPServer, method, path, token, body string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	req.RemoteAddr = "127.0.0.1:12345"
	req.Header.Set("Content-Type", "application/json")
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	rec := httptest.NewRecorder()
	srv.handleHumanRequestRespond(rec, req)
	return rec
}

func TestHITLHTTPRespondRequiresDedicatedAuth(t *testing.T) {
	store := newHITLTestStore(t, "approval", time.Now().Add(time.Minute))
	srv := &HTTPServer{hitlStore: store}
	if got := hitlHTTPCall(srv, "POST", "/v1/human-requests/req-1:respond", "", `{"status":"approved"}`); got.Code != http.StatusServiceUnavailable {
		t.Fatalf("disabled endpoint: got %d", got.Code)
	}
	srv.SetHumanRequestToken("short")
	if srv.hitlHTTPToken != "" {
		t.Fatal("short token should not enable endpoint")
	}
	srv.SetHumanRequestToken(hitlTestToken)
	if got := hitlHTTPCall(srv, "POST", "/v1/human-requests/req-1:respond", "", `{"status":"approved"}`); got.Code != http.StatusUnauthorized {
		t.Fatalf("missing token: got %d", got.Code)
	}
	if got := hitlHTTPCall(srv, "POST", "/v1/human-requests/req-1:respond", "invalid", `{"status":"approved"}`); got.Code != http.StatusUnauthorized {
		t.Fatalf("wrong token: got %d", got.Code)
	}
	if got := hitlHTTPCall(srv, "GET", "/v1/human-requests/req-1:respond", hitlTestToken, ""); got.Code != http.StatusMethodNotAllowed {
		t.Fatalf("wrong method: got %d", got.Code)
	}
	before, _ := store.Get(context.Background(), "req-1")
	if before.Status != "pending" {
		t.Fatalf("unauthenticated request changed hold to %s", before.Status)
	}
}

func TestHITLHTTPRespondRejectsUnencryptedRemoteRequest(t *testing.T) {
	srv := &HTTPServer{hitlStore: newHITLTestStore(t, "approval", time.Now().Add(time.Minute))}
	srv.SetHumanRequestToken(hitlTestToken)
	req := httptest.NewRequest("POST", "/v1/human-requests/req-1:respond", strings.NewReader(`{"status":"approved"}`))
	req.RemoteAddr = "198.51.100.4:9000"
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+hitlTestToken)
	rec := httptest.NewRecorder()
	srv.handleHumanRequestRespond(rec, req)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("unencrypted remote request: got %d", rec.Code)
	}
}

func TestHITLHTTPRespondRecordsOnlyWonCAS(t *testing.T) {
	store := newHITLTestStore(t, "approval", time.Now().Add(time.Minute))
	srv := &HTTPServer{hitlStore: store}
	srv.SetHumanRequestToken(hitlTestToken)
	rec := hitlHTTPCall(srv, "POST", "/v1/human-requests/req-1:respond", hitlTestToken, `{"status":"approved","response":"yes"}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("response: got %d: %s", rec.Code, rec.Body.String())
	}
	row, err := store.Get(context.Background(), "req-1")
	if err != nil || row.Status != "approved" || row.Response != "yes" || !strings.HasPrefix(row.RespondedBy, "http:") {
		t.Fatalf("stored response was not verified: %+v, %v", row, err)
	}
	// A previously decided row must not return success on the second call.
	if got := hitlHTTPCall(srv, "POST", "/v1/human-requests/req-1:respond", hitlTestToken, `{"status":"rejected"}`); got.Code != http.StatusConflict {
		t.Fatalf("already decided: got %d", got.Code)
	}
}

type noWriteHITLStore struct{ shuttle.HumanRequestStore }

func (s noWriteHITLStore) RespondToRequest(_ context.Context, _, _, _, _ string, _ map[string]interface{}) error {
	return nil // emulate a lost CAS write
}

func TestHITLHTTPRespondRejectsLostCAS(t *testing.T) {
	store := newHITLTestStore(t, "approval", time.Now().Add(time.Minute))
	srv := &HTTPServer{hitlStore: noWriteHITLStore{store}}
	srv.SetHumanRequestToken(hitlTestToken)
	if got := hitlHTTPCall(srv, "POST", "/v1/human-requests/req-1:respond", hitlTestToken, `{"status":"approved"}`); got.Code != http.StatusConflict {
		t.Fatalf("unrecorded response: got %d", got.Code)
	}
}

func TestHITLHTTPRespondRefusesParkedExpiredAndMalformed(t *testing.T) {
	cases := []struct {
		name    string
		kind    string
		expires time.Time
		path    string
		body    string
		want    int
	}{
		{"parked", "parked", time.Now().Add(time.Minute), "/v1/human-requests/req-1:respond", `{"status":"approved"}`, http.StatusConflict},
		{"expired", "approval", time.Now().Add(-time.Minute), "/v1/human-requests/req-1:respond", `{"status":"approved"}`, http.StatusConflict},
		{"unknown fields", "approval", time.Now().Add(time.Minute), "/v1/human-requests/req-1:respond", `{"status":"approved","foo":1}`, http.StatusBadRequest},
		{"trailing JSON", "approval", time.Now().Add(time.Minute), "/v1/human-requests/req-1:respond", `{"status":"approved"}{}`, http.StatusBadRequest},
		{"invalid status", "approval", time.Now().Add(time.Minute), "/v1/human-requests/req-1:respond", `{"status":"Approved"}`, http.StatusBadRequest},
		{"oversized", "approval", time.Now().Add(time.Minute), "/v1/human-requests/req-1:respond", `{"status":"approved","response":"` + strings.Repeat("a", 17<<10) + `"}`, http.StatusRequestEntityTooLarge},
		{"nested path", "approval", time.Now().Add(time.Minute), "/v1/human-requests/other/req-1:respond", `{"status":"approved"}`, http.StatusBadRequest},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			srv := &HTTPServer{hitlStore: newHITLTestStore(t, tc.kind, tc.expires)}
			srv.SetHumanRequestToken(hitlTestToken)
			got := hitlHTTPCall(srv, "POST", tc.path, hitlTestToken, tc.body)
			if got.Code != tc.want {
				t.Fatalf("got %d want %d: %s", got.Code, tc.want, got.Body.String())
			}
		})
	}
}

type tenantCheckedHITLStore struct{ shuttle.HumanRequestStore }

func (s tenantCheckedHITLStore) Get(ctx context.Context, id string) (*shuttle.HumanRequest, error) {
	if postgres.UserIDFromContext(ctx) != "user-123" {
		return nil, fmt.Errorf("missing verified tenant identity")
	}
	return s.HumanRequestStore.Get(ctx, id)
}

func TestHITLHTTPRespondTenantJWTContext(t *testing.T) {
	secret := []byte("secret-for-test-jwt-only")
	auth := testHS256Authenticator(t, secret)
	store := tenantCheckedHITLStore{newHITLTestStore(t, "approval", time.Now().Add(time.Minute))}
	srv := &HTTPServer{hitlStore: store}
	srv.SetHumanRequestAuthenticator(auth)
	path := "/v1/human-requests/req-1:respond"
	body := `{"status":"approved","response":"yes"}`
	if got := hitlHTTPCall(srv, "POST", path, "", body); got.Code != http.StatusUnauthorized {
		t.Fatalf("missing JWT: got %d", got.Code)
	}
	if got := hitlHTTPCall(srv, "POST", path, "not-a-jwt", body); got.Code != http.StatusUnauthorized {
		t.Fatalf("invalid JWT: got %d", got.Code)
	}
	jwt := mintHS256(t, secret, validClaims())
	got := hitlHTTPCall(srv, "POST", path, jwt, body)
	if got.Code != http.StatusOK {
		t.Fatalf("valid JWT: got %d: %s", got.Code, got.Body.String())
	}
	row, err := store.Get(postgres.ContextWithUserID(context.Background(), "user-123"), "req-1")
	if err != nil || !strings.HasPrefix(row.RespondedBy, "user:user-123:") {
		t.Fatalf("audit actor missing verified tenant subject: %+v (%v)", row, err)
	}
}
