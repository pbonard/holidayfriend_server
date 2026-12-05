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

// grpcCallTimeout bounds one call, a vitess query behind holidayfriend-server
const grpcCallTimeout = 5 * time.Second

// GRPCClient is holidayfriend-server's grpc: it reads the posts and profiles, and saves the profiles' taste vectors
// back, vitess has them all
type GRPCClient interface {
	// GetPost is the post as it is now with its cities, nil when it's gone
	GetPost(ctx context.Context, id uuid.UUID) (*dto.Post, error)
	// GetProfile is the profile as it is now, nil when there's none
	GetProfile(ctx context.Context, userId uuid.UUID) (*dto.Profile, error)
	// ApplyTaste moves the user's behavioral tastes toward the post's vector, once per eventId: a replay does nothing
	ApplyTaste(ctx context.Context, userId, eventId uuid.UUID, postVector []float32, weight float32) error
	// ApplyProfileTaste is ApplyTaste toward the profile's slot 0 taste, which holidayfriend-server reads: nothing when
	// it has none
	ApplyProfileTaste(ctx context.Context, userId, eventId, profileUserId uuid.UUID, weight float32) error
	// SaveTaste adds the user's vector of the slot, or replaces it
	SaveTaste(ctx context.Context, userId uuid.UUID, slot uint32, vector []float32, weight float32) error
	// DeleteTaste of a slot that isn't there is fine
	DeleteTaste(ctx context.Context, userId uuid.UUID, slot uint32) error
	Close() error
}

type grpcClient struct {
	conn              *grpc.ClientConn
	postGRPCClient    proto.PostServiceClient
	profileGRPCClient proto.ProfileServiceClient
}

// NewGRPCClient is of holidayfriend-server's grpc at address, host:port. its services share one connection: one
// server behind one name, so one connection does. it connects on the first call, and again after the connection
// fails
func NewGRPCClient(address string) (GRPCClient, error) {
	conn, err := grpc.NewClient(address, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil, fmt.Errorf("fail to make the holidayfriend-server connection: %w", err)
	}
	return &grpcClient{
		conn:              conn,
		postGRPCClient:    proto.NewPostServiceClient(conn),
		profileGRPCClient: proto.NewProfileServiceClient(conn),
	}, nil
}

func (c *grpcClient) GetPost(ctx context.Context, id uuid.UUID) (*dto.Post, error) {
	ctx, cancel := context.WithTimeout(ctx, grpcCallTimeout)
	defer cancel()
	res, err := c.postGRPCClient.GetPost(ctx, &proto.GetPostRequest{Id: id[:]})
	if err != nil {
		return nil, fmt.Errorf("fail to get a post: %w", err)
	}
	if res.Post == nil {
		return nil, nil
	}
	return postOf(res.Post)
}

func (c *grpcClient) GetProfile(ctx context.Context, userId uuid.UUID) (*dto.Profile, error) {
	ctx, cancel := context.WithTimeout(ctx, grpcCallTimeout)
	defer cancel()
	res, err := c.profileGRPCClient.GetProfile(ctx, &proto.GetProfileRequest{UserId: userId[:]})
	if err != nil {
		return nil, fmt.Errorf("fail to get a profile: %w", err)
	}
	if res.Profile == nil {
		return nil, nil
	}
	return profileOf(res.Profile), nil
}

func (c *grpcClient) ApplyTaste(ctx context.Context, userId, eventId uuid.UUID, postVector []float32, weight float32) error {
	ctx, cancel := context.WithTimeout(ctx, grpcCallTimeout)
	defer cancel()
	_, err := c.profileGRPCClient.ApplyTaste(ctx, &proto.ApplyTasteRequest{UserId: userId[:], EventId: eventId[:], PostVector: postVector, Weight: weight})
	if err != nil {
		return fmt.Errorf("fail to apply a taste: %w", err)
	}
	return nil
}

func (c *grpcClient) ApplyProfileTaste(ctx context.Context, userId, eventId, profileUserId uuid.UUID, weight float32) error {
	ctx, cancel := context.WithTimeout(ctx, grpcCallTimeout)
	defer cancel()
	_, err := c.profileGRPCClient.ApplyTaste(ctx, &proto.ApplyTasteRequest{UserId: userId[:], EventId: eventId[:], ProfileUserId: profileUserId[:], Weight: weight})
	if err != nil {
		return fmt.Errorf("fail to apply a profile's taste: %w", err)
	}
	return nil
}

func (c *grpcClient) SaveTaste(ctx context.Context, userId uuid.UUID, slot uint32, vector []float32, weight float32) error {
	ctx, cancel := context.WithTimeout(ctx, grpcCallTimeout)
	defer cancel()
	_, err := c.profileGRPCClient.SaveTaste(ctx, &proto.SaveTasteRequest{UserId: userId[:], Slot: slot, Vector: vector, Weight: weight})
	if err != nil {
		return fmt.Errorf("fail to save a taste: %w", err)
	}
	return nil
}

func (c *grpcClient) DeleteTaste(ctx context.Context, userId uuid.UUID, slot uint32) error {
	ctx, cancel := context.WithTimeout(ctx, grpcCallTimeout)
	defer cancel()
	_, err := c.profileGRPCClient.DeleteTaste(ctx, &proto.DeleteTasteRequest{UserId: userId[:], Slot: slot})
	if err != nil {
		return fmt.Errorf("fail to delete a taste: %w", err)
	}
	return nil
}

func (c *grpcClient) Close() error {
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

func profileOf(in *proto.Profile) *dto.Profile {
	return &dto.Profile{
		AboutMe:          in.AboutMe,
		Languages:        in.Languages,
		Obsession:        in.Obsession,
		LocalSpot:        in.LocalSpot,
		BestTrip:         in.BestTrip,
		DreamDestination: in.DreamDestination,
		FunFact:          in.FunFact,
	}
}
