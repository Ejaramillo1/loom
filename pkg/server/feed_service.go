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
	"github.com/teradata-labs/loom/pkg/feed"
	"github.com/teradata-labs/loom/pkg/types"
)

// FeedServiceImpl implements the loomv1.FeedServiceServer gRPC interface.
// It delegates to the feed.Ledger and derives the author from the
// authenticated principal, never from the request body.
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
	principal := types.UserIDOrDefault(ctx)
	resp, err := s.ledger.Append(ctx, principal, req)
	if err != nil {
		return nil, feedStatusError(err)
	}
	return resp, nil
}

// ReadFeed returns one page of a project's committed events.
func (s *FeedServiceImpl) ReadFeed(ctx context.Context, req *loomv1.ReadFeedRequest) (*loomv1.ReadFeedResponse, error) {
	resp, err := s.ledger.Read(ctx, req)
	if err != nil {
		return nil, feedStatusError(err)
	}
	return resp, nil
}

// feedStatusError maps feed domain errors to gRPC status codes.
func feedStatusError(err error) error {
	switch {
	case errors.Is(err, feed.ErrConflict):
		return status.Error(codes.AlreadyExists, err.Error())
	case errors.Is(err, feed.ErrInvalidCursor), errors.Is(err, feed.ErrValidation):
		return status.Error(codes.InvalidArgument, err.Error())
	default:
		return status.Error(codes.Internal, err.Error())
	}
}
