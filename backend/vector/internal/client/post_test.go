package client

import (
	"backend/common/proto"
	"backend/vector/internal/dto"
	"context"
	"net"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type fakePostServer struct {
	proto.UnimplementedPostServiceServer
	posts map[uuid.UUID]*proto.Post
}

func (s *fakePostServer) GetPost(_ context.Context, in *proto.GetPostRequest) (*proto.GetPostResponse, error) {
	id, err := uuid.FromBytes(in.Id)
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, "id is not a uuid")
	}
	return &proto.GetPostResponse{Post: s.posts[id]}, nil
}

func postClientOf(t *testing.T, posts map[uuid.UUID]*proto.Post) PostClient {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	server := grpc.NewServer()
	proto.RegisterPostServiceServer(server, &fakePostServer{posts: posts})
	go server.Serve(lis)
	t.Cleanup(server.Stop)

	conn, err := NewServerConn(lis.Addr().String())
	require.NoError(t, err)
	t.Cleanup(func() { conn.Close() })
	return NewPostClient(conn)
}

func TestGetPostReadsThePostWithItsCities(t *testing.T) {
	id, userId := uuid.UUID{15: 1}, uuid.UUID{15: 2}
	c := postClientOf(t, map[uuid.UUID]*proto.Post{id: {
		Id: id[:], UserId: userId[:], Role: "traveler", Title: "title", Body: "body",
		Places: []*proto.Place{{Country: "JP", City: "Tokyo"}},
	}})

	post, err := c.GetPost(context.Background(), id)
	require.NoError(t, err)
	assert.Equal(t, &dto.Post{
		Id: id, UserId: userId, Role: "traveler", Title: "title", Body: "body",
		Places: []dto.Place{{Country: "JP", City: "Tokyo"}},
	}, post)
}

func TestGetPostIsNilForAPostThatIsGone(t *testing.T) {
	post, err := postClientOf(t, nil).GetPost(context.Background(), uuid.UUID{15: 1})
	require.NoError(t, err)
	assert.Nil(t, post)
}

func TestGetPostFailsOnABadId(t *testing.T) {
	_, err := postOf(&proto.Post{Id: []byte("nope")})
	assert.Error(t, err)
}
