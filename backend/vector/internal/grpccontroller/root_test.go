package grpccontroller

import (
	"backend/common/proto"
	"backend/vector/internal/client"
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
	// RecommendedPosts'
	posts  []client.ScoredId
	tastes [][]float32
	place  client.Place
	cursor uuid.UUID
	limit  int
}

func (s *fakeService) IndexPost(context.Context, uuid.UUID) error { return nil }

func (s *fakeService) IndexProfile(context.Context, uuid.UUID) error { return nil }

func (s *fakeService) UpdateTaste(context.Context, uuid.UUID, dto.UserTasteEvent) error {
	return nil
}

func (s *fakeService) RelatedPosts(context.Context, uuid.UUID, string, string, string, int) ([]uuid.UUID, error) {
	return s.ids, s.err
}

func (s *fakeService) RecommendedPosts(_ context.Context, tastes [][]float32, place client.Place, cursor uuid.UUID, limit int) ([]client.ScoredId, error) {
	s.tastes, s.place, s.cursor, s.limit = tastes, place, cursor, limit
	return s.posts, s.err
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

func recommendedRequest() *proto.RecommendedPostsRequest {
	return &proto.RecommendedPostsRequest{
		Tastes:  []*proto.Taste{{Vector: make([]float32, client.Dimension)}},
		Country: "KR",
		City:    "Seoul",
		Limit:   10,
	}
}

func TestRecommendedPostsGivesTheIdsAsBytesInOrder(t *testing.T) {
	posts := []client.ScoredId{{Id: uuid.UUID{15: 2}, Score: 0.9}, {Id: uuid.UUID{15: 3}, Score: 0.5}}
	s := &fakeService{posts: posts}
	res, err := NewGRPCController(s).RecommendedPosts(context.Background(), recommendedRequest())
	require.NoError(t, err)
	assert.Equal(t, [][]byte{posts[0].Id[:], posts[1].Id[:]}, res.Ids)
	assert.Equal(t, client.Place{Country: "KR", City: "Seoul"}, s.place)
	assert.Len(t, s.tastes, 1)
	assert.Equal(t, uuid.Nil, s.cursor)
	assert.Equal(t, 10, s.limit)
}

func TestRecommendedPostsGivesTheCursorToTheService(t *testing.T) {
	in := recommendedRequest()
	cursor := uuid.UUID{15: 7}
	in.Cursor = cursor[:]
	s := &fakeService{}
	_, err := NewGRPCController(s).RecommendedPosts(context.Background(), in)
	require.NoError(t, err)
	assert.Equal(t, cursor, s.cursor)
}

func TestRecommendedPostsOfNoPlaceAreGlobal(t *testing.T) {
	in := recommendedRequest()
	in.Country, in.City = "", ""
	s := &fakeService{}
	_, err := NewGRPCController(s).RecommendedPosts(context.Background(), in)
	require.NoError(t, err)
	assert.Equal(t, client.Place{}, s.place)
}

func TestRecommendedPostsRejectsABadRequest(t *testing.T) {
	for _, change := range []func(*proto.RecommendedPostsRequest){
		func(r *proto.RecommendedPostsRequest) { r.Tastes = nil },
		func(r *proto.RecommendedPostsRequest) {
			for range maxTastes {
				r.Tastes = append(r.Tastes, r.Tastes[0])
			}
		},
		func(r *proto.RecommendedPostsRequest) { r.Tastes[0].Vector = []float32{1} },
		func(r *proto.RecommendedPostsRequest) { r.Country = "" },
		func(r *proto.RecommendedPostsRequest) { r.Limit = 0 },
		func(r *proto.RecommendedPostsRequest) { r.Limit = maxLimit + 1 },
		func(r *proto.RecommendedPostsRequest) { r.Cursor = []byte("nope") },
	} {
		in := recommendedRequest()
		change(in)
		_, err := NewGRPCController(&fakeService{}).RecommendedPosts(context.Background(), in)
		assert.Equal(t, codes.InvalidArgument, status.Code(err))
	}
}

func TestRecommendedPostsFailsInternallyWithTheService(t *testing.T) {
	_, err := NewGRPCController(&fakeService{err: errors.New("milvus is away")}).RecommendedPosts(context.Background(), recommendedRequest())
	assert.Equal(t, codes.Internal, status.Code(err))
}
