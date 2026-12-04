package service

import (
	"backend/vector/internal/client"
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
}

type service struct {
	post      client.PostClient
	embedding client.EmbeddingClient
	milvus    client.MilvusClient
}

func NewService(p client.PostClient, e client.EmbeddingClient, m client.MilvusClient) Service {
	return &service{post: p, embedding: e, milvus: m}
}
