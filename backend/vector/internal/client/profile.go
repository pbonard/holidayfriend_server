package client

import (
	"backend/common/proto"
	"backend/vector/internal/dto"
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"
	"google.golang.org/grpc"
)

// profileCallTimeout bounds one call, a vitess query behind holidayfriend-server
const profileCallTimeout = 5 * time.Second

// ProfileClient reads the profiles from holidayfriend-server and saves their taste vectors back, vitess has both
type ProfileClient interface {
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
}

type profileClient struct {
	client proto.ProfileServiceClient
}

// NewProfileClient asks over conn, NewServerConn's
func NewProfileClient(conn grpc.ClientConnInterface) ProfileClient {
	return &profileClient{client: proto.NewProfileServiceClient(conn)}
}

func (c *profileClient) GetProfile(ctx context.Context, userId uuid.UUID) (*dto.Profile, error) {
	ctx, cancel := context.WithTimeout(ctx, profileCallTimeout)
	defer cancel()
	res, err := c.client.GetProfile(ctx, &proto.GetProfileRequest{UserId: userId[:]})
	if err != nil {
		return nil, fmt.Errorf("fail to get a profile: %w", err)
	}
	if res.Profile == nil {
		return nil, nil
	}
	return profileOf(res.Profile), nil
}

func (c *profileClient) ApplyTaste(ctx context.Context, userId, eventId uuid.UUID, postVector []float32, weight float32) error {
	ctx, cancel := context.WithTimeout(ctx, profileCallTimeout)
	defer cancel()
	_, err := c.client.ApplyTaste(ctx, &proto.ApplyTasteRequest{UserId: userId[:], EventId: eventId[:], PostVector: postVector, Weight: weight})
	if err != nil {
		return fmt.Errorf("fail to apply a taste: %w", err)
	}
	return nil
}

func (c *profileClient) ApplyProfileTaste(ctx context.Context, userId, eventId, profileUserId uuid.UUID, weight float32) error {
	ctx, cancel := context.WithTimeout(ctx, profileCallTimeout)
	defer cancel()
	_, err := c.client.ApplyTaste(ctx, &proto.ApplyTasteRequest{UserId: userId[:], EventId: eventId[:], ProfileUserId: profileUserId[:], Weight: weight})
	if err != nil {
		return fmt.Errorf("fail to apply a profile's taste: %w", err)
	}
	return nil
}

func (c *profileClient) SaveTaste(ctx context.Context, userId uuid.UUID, slot uint32, vector []float32, weight float32) error {
	ctx, cancel := context.WithTimeout(ctx, profileCallTimeout)
	defer cancel()
	_, err := c.client.SaveTaste(ctx, &proto.SaveTasteRequest{UserId: userId[:], Slot: slot, Vector: vector, Weight: weight})
	if err != nil {
		return fmt.Errorf("fail to save a taste: %w", err)
	}
	return nil
}

func (c *profileClient) DeleteTaste(ctx context.Context, userId uuid.UUID, slot uint32) error {
	ctx, cancel := context.WithTimeout(ctx, profileCallTimeout)
	defer cancel()
	_, err := c.client.DeleteTaste(ctx, &proto.DeleteTasteRequest{UserId: userId[:], Slot: slot})
	if err != nil {
		return fmt.Errorf("fail to delete a taste: %w", err)
	}
	return nil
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
