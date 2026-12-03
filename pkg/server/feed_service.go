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

package server

import (
	"context"
	"errors"

	"go.uber.org/zap"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	loomv1 "github.com/teradata-labs/loom/gen/go/loom/v1"
	"github.com/teradata-labs/loom/pkg/backends/supabase"
	"github.com/teradata-labs/loom/pkg/feed"
	"github.com/teradata-labs/loom/pkg/types"
)

// FeedServiceImpl implements the loomv1.FeedServiceServer gRPC interface.
// It delegates to the feed.Ledger, derives the author from the authenticated
// principal (never the request body), and enforces per-project read/append
// rights.
type FeedServiceImpl struct {
	loomv1.UnimplementedFeedServiceServer
	ledger *feed.Ledger
	logger *zap.Logger
}

// NewFeedServiceImpl creates a new FeedService gRPC handler.
func NewFeedServiceImpl(ledger *feed.Ledger, logger *zap.Logger) *FeedServiceImpl {
	if logger == nil {
		logger = zap.NewNop()
	}
	return &FeedServiceImpl{ledger: ledger, logger: logger}
}

// AppendFeed commits one event to a project's log.
func (s *FeedServiceImpl) AppendFeed(ctx context.Context, req *loomv1.AppendFeedRequest) (*loomv1.AppendFeedResponse, error) {
	principal, err := requirePrincipal(ctx)
	if err != nil {
		return nil, err
	}
	resp, err := s.ledger.Append(ctx, principal, req)
	if err != nil {
		return nil, feedStatusError(err)
	}
	return resp, nil
}

// ReadFeed returns one page of a project's committed events.
func (s *FeedServiceImpl) ReadFeed(ctx context.Context, req *loomv1.ReadFeedRequest) (*loomv1.ReadFeedResponse, error) {
	principal, err := requirePrincipal(ctx)
	if err != nil {
		return nil, err
	}
	resp, err := s.ledger.Read(ctx, principal, req)
	if err != nil {
		return nil, feedStatusError(err)
	}
	return resp, nil
}

// GrantAccess grants read/append rights on a project to a principal.
func (s *FeedServiceImpl) GrantAccess(ctx context.Context, req *loomv1.GrantAccessRequest) (*loomv1.GrantAccessResponse, error) {
	principal, err := requirePrincipal(ctx)
	if err != nil {
		return nil, err
	}
	if req == nil || req.Project == "" || req.Principal == "" {
		return nil, status.Error(codes.InvalidArgument, "project and principal are required")
	}
	if err := s.ledger.GrantAccess(ctx, principal, req.Project, req.Principal, req.CanRead, req.CanAppend); err != nil {
		return nil, feedStatusError(err)
	}
	return &loomv1.GrantAccessResponse{Ok: true}, nil
}

// RegisterEvidence durably records an artifact in the project's evidence
// registry. The author is server-derived from the authenticated principal.
func (s *FeedServiceImpl) RegisterEvidence(ctx context.Context, req *loomv1.RegisterEvidenceRequest) (*loomv1.RegisterEvidenceResponse, error) {
	principal, err := requirePrincipal(ctx)
	if err != nil {
		return nil, err
	}
	if req == nil || req.EvidenceId == "" || req.Project == "" || req.Version == "" || req.Sha256 == "" {
		return nil, status.Error(codes.InvalidArgument, "evidence_id, project, version and sha256 are required")
	}
	if err := s.ledger.RegisterEvidence(ctx, principal, feed.Evidence{
		EvidenceID: req.EvidenceId,
		Project:    req.Project,
		Version:    req.Version,
		SHA256:     req.Sha256,
		Selector:   req.Selector,
		Content:    req.Content,
	}); err != nil {
		return nil, feedStatusError(err)
	}
	return &loomv1.RegisterEvidenceResponse{Ok: true}, nil
}

// requirePrincipal extracts the authenticated principal and refuses both the
// unauthenticated fallback and the caller-supplied x-user-id path: the feed
// only accepts a principal whose JWT was verified by the Supabase
// authenticator, which attaches claims to the context. The legacy x-user-id
// header and the default-user fallback set no claims.
func requirePrincipal(ctx context.Context) (string, error) {
	if _, ok := supabase.JWTFromContext(ctx); !ok {
		return "", status.Error(codes.Unauthenticated, "verified authentication required")
	}
	p := types.UserIDFromContext(ctx)
	if p == "" {
		return "", status.Error(codes.Unauthenticated, "authentication required")
	}
	return p, nil
}

// feedStatusError maps feed domain errors to gRPC status codes.
func feedStatusError(err error) error {
	switch {
	case errors.Is(err, feed.ErrForbidden):
		return status.Error(codes.PermissionDenied, err.Error())
	case errors.Is(err, feed.ErrConflict):
		return status.Error(codes.AlreadyExists, err.Error())
	case errors.Is(err, feed.ErrInvalidCursor), errors.Is(err, feed.ErrValidation):
		return status.Error(codes.InvalidArgument, err.Error())
	default:
		return status.Error(codes.Internal, err.Error())
	}
}
