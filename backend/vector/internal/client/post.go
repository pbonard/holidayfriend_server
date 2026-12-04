package client

import (
	"backend/common/proto"
	"backend/vector/internal/dto"
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// postCallTimeout bounds a read of one post, a vitess query behind holidayfriend-server
const postCallTimeout = 5 * time.Second

// PostClient reads the posts from holidayfriend-server, which has them in vitess
type PostClient interface {
	// GetPost is the post as it is now with its cities, nil when it's gone
	GetPost(ctx context.Context, id uuid.UUID) (*dto.Post, error)
	Close() error
}

type postClient struct {
	conn   *grpc.ClientConn
	client proto.PostServiceClient
}

// NewPostClient is a client of holidayfriend-server's grpc at address, host:port. it connects on the first call,
// and again after the connection fails
func NewPostClient(address string) (PostClient, error) {
	conn, err := grpc.NewClient(address, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil, fmt.Errorf("fail to make the post client: %w", err)
	}
	return &postClient{conn: conn, client: proto.NewPostServiceClient(conn)}, nil
}

func (c *postClient) GetPost(ctx context.Context, id uuid.UUID) (*dto.Post, error) {
	ctx, cancel := context.WithTimeout(ctx, postCallTimeout)
	defer cancel()
	res, err := c.client.GetPost(ctx, &proto.GetPostRequest{Id: id[:]})
	if err != nil {
		return nil, fmt.Errorf("fail to get a post: %w", err)
	}
	if res.Post == nil {
		return nil, nil
	}
	return postOf(res.Post)
}

func (c *postClient) Close() error {
	return c.conn.Close()
}

func postOf(in *proto.Post) (*dto.Post, error) {
	id, err := uuid.FromBytes(in.Id)
	if err != nil {
		return nil, fmt.Errorf("a post's id isn't a uuid: %w", err)
	}
	userId, err := uuid.FromBytes(in.UserId)
	if err != nil {
		return nil, fmt.Errorf("a post's userId isn't a uuid: %w", err)
	}
	places := make([]dto.Place, len(in.Places))
	for i, place := range in.Places {
		places[i] = dto.Place{Country: place.Country, City: place.City}
	}
	return &dto.Post{Id: id, UserId: userId, Role: in.Role, Title: in.Title, Body: in.Body, Places: places}, nil
}
