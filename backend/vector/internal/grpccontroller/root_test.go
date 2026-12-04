package grpccontroller

import (
	"backend/common/proto"
	"backend/vector/internal/dto"
	"context"
	"errors"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type fakeService struct {
	ids []uuid.UUID
	err error
}

func (s *fakeService) IndexPost(context.Context, uuid.UUID) error { return nil }

func (s *fakeService) IndexProfile(context.Context, uuid.UUID) error { return nil }

func (s *fakeService) UpdateTaste(context.Context, uuid.UUID, dto.UserTasteEvent) error {
	return nil
}

func (s *fakeService) RelatedPosts(context.Context, uuid.UUID, string, string, string, int) ([]uuid.UUID, error) {
	return s.ids, s.err
}

func request() *proto.RelatedPostsRequest {
	id := uuid.UUID{15: 1}
	return &proto.RelatedPostsRequest{Id: id[:], Role: "local", Country: "KR", City: "Seoul", Limit: 10}
}

func TestRelatedPostsGivesTheIdsAsBytesInOrder(t *testing.T) {
	ids := []uuid.UUID{{15: 2}, {15: 3}}
	res, err := NewGRPCController(&fakeService{ids: ids}).RelatedPosts(context.Background(), request())
	require.NoError(t, err)
	assert.Equal(t, [][]byte{ids[0][:], ids[1][:]}, res.Ids)
}

func TestRelatedPostsRejectsABadRequest(t *testing.T) {
	for _, change := range []func(*proto.RelatedPostsRequest){
		func(r *proto.RelatedPostsRequest) { r.Id = []byte("nope") },
		func(r *proto.RelatedPostsRequest) { r.Role = "" },
		func(r *proto.RelatedPostsRequest) { r.City = "" },
		func(r *proto.RelatedPostsRequest) { r.Limit = 0 },
		func(r *proto.RelatedPostsRequest) { r.Limit = maxLimit + 1 },
	} {
		in := request()
		change(in)
		_, err := NewGRPCController(&fakeService{}).RelatedPosts(context.Background(), in)
		assert.Equal(t, codes.InvalidArgument, status.Code(err))
	}
}

func TestRelatedPostsFailsInternallyWithTheService(t *testing.T) {
	_, err := NewGRPCController(&fakeService{err: errors.New("milvus is away")}).RelatedPosts(context.Background(), request())
	assert.Equal(t, codes.Internal, status.Code(err))
}
