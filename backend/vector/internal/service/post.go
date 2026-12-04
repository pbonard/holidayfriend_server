package service

import (
	"backend/vector/internal/client"
	"context"
	"slices"

	"github.com/google/uuid"
)

// embeddedBody is the characters of a post's body that are embedded: what it's about is said by then, and the model
// takes only so much
const embeddedBody = 2_000

func (s *service) IndexPost(ctx context.Context, id uuid.UUID) error {
	post, err := s.postClient.GetPost(ctx, id)
	if err != nil {
		return err
	}
	if post == nil {
		return s.milvusClient.DeletePost(ctx, id)
	}
	vector, err := s.embeddingClient.Embed(ctx, embeddedText(post.Title, post.Body))
	if err != nil {
		return err
	}
	return s.milvusClient.UpsertPost(ctx, client.NewIndexedPost(*post, vector))
}

// embeddedText is not its cities: a search filters by them, and two posts aren't alike for being in the same one
func embeddedText(title, body string) string {
	runes := []rune(body)
	if len(runes) > embeddedBody {
		body = string(runes[:embeddedBody])
	}
	return title + "\n\n" + body
}

func (s *service) RelatedPosts(ctx context.Context, id uuid.UUID, role, country, city string, limit int) ([]uuid.UUID, error) {
	vector, err := s.milvusClient.FindVector(ctx, id)
	if err != nil || vector == nil {
		return nil, err
	}
	relatedTo := client.Related{Vector: vector, Role: role, Country: country, City: city}
	ids, err := s.milvusClient.SearchRelated(ctx, relatedTo, id, limit)
	if err != nil || len(ids) >= limit {
		return ids, err
	}
	relatedTo.City = ""
	// the country's include the city's found already, so it's asked for as many and those are skipped
	rest, err := s.milvusClient.SearchRelated(ctx, relatedTo, id, limit)
	if err != nil {
		return nil, err
	}
	for _, restId := range rest {
		if len(ids) == limit {
			break
		}
		if !slices.Contains(ids, restId) {
			ids = append(ids, restId)
		}
	}
	return ids, nil
}
