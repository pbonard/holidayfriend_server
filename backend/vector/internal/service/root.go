package service

import (
	"backend/vector/internal/client"
	"backend/vector/internal/dto"
	"context"

	"github.com/google/uuid"
)

type Service interface {
	// IndexPost puts the post as it is now in milvus, or takes it out when it's gone. doing it again is fine, so a
	// rebalance, a shutdown or the retry job can repeat it
	IndexPost(ctx context.Context, id uuid.UUID) error
	// RelatedPosts is the posts most like the post of id by people of the role: of the city first, then of the rest
	// of its country. the nearest first, none when it isn't indexed yet
	RelatedPosts(ctx context.Context, id uuid.UUID, role, country, city string, limit int) ([]uuid.UUID, error)
	// IndexProfile saves the answered fields of the user's profile as it is now as their slot 0 taste, or takes it
	// out when the profile is gone or none is answered. doing it again is fine, like IndexPost
	IndexProfile(ctx context.Context, userId uuid.UUID) error
	// UpdateTaste has holidayfriend-server move the user's behavioral tastes toward the event's post or profile by its
	// weight, once per eventId: doing it again is fine, like IndexPost. nothing when the post is gone
	UpdateTaste(ctx context.Context, userId uuid.UUID, event dto.UserTasteEvent) error
}

type service struct {
	postClient      client.PostClient
	profileClient   client.ProfileClient
	embeddingClient client.EmbeddingClient
	milvusClient    client.MilvusClient
}

func NewService(p client.PostClient, pr client.ProfileClient, e client.EmbeddingClient, m client.MilvusClient) Service {
	return &service{postClient: p, profileClient: pr, embeddingClient: e, milvusClient: m}
}
