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
	// RelatedPosts is the posts most like the post of id by people of the role, as RecommendedPosts with the post's
	// vector for the tastes and from the same posts kept: of the city first, then of the rest of its country. none
	// when it isn't indexed yet or no place has vectors yet
	RelatedPosts(ctx context.Context, id uuid.UUID, role, country, city string, limit int) ([]uuid.UUID, error)
	// RecommendedPosts is the posts of the place most like the person's tastes, by locals and travelers both: the
	// place's k-means vectors nearest the tastes, of its country or global when it has none, then the posts of the
	// place alone nearest each, kept in valkey a while. the best first, by how alike and how new they are (blendedScore),
	// limit of them after the post of cursor, the last of the page before: from the first for uuid.Nil, or one no
	// longer in the list. none when no place has vectors yet
	RecommendedPosts(ctx context.Context, tastes [][]float32, place client.Place, cursor uuid.UUID, limit int) ([]client.ScoredId, error)
	// IndexProfile saves the answered fields of the user's profile as it is now as their slot 0 taste, or takes it
	// out when the profile is gone or none is answered. doing it again is fine, like IndexPost
	IndexProfile(ctx context.Context, userId uuid.UUID) error
	// UpdateTaste has holidayfriend-server move the user's behavioral tastes toward the event's post or profile by its
	// weight, once per eventId: doing it again is fine, like IndexPost. nothing when the post is gone
	UpdateTaste(ctx context.Context, userId uuid.UUID, event dto.UserTasteEvent) error
}

type service struct {
	grpcClient      client.GRPCClient
	embeddingClient client.EmbeddingClient
	milvusClient    client.MilvusClient
	valkeyClient    client.ValkeyClient
}

func NewService(g client.GRPCClient, e client.EmbeddingClient, m client.MilvusClient, k client.ValkeyClient) Service {
	return &service{grpcClient: g, embeddingClient: e, milvusClient: m, valkeyClient: k}
}
