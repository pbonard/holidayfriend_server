package service

import (
	"backend/vector/internal/client"
	"context"
	"slices"
	"time"

	"github.com/google/uuid"
)

// embeddedBodyCutOff is the characters of a post's body that are embedded: what it's about is said by then, and the model
// takes only so much
const embeddedBodyCutOff = 2_000

func (s *service) IndexPost(ctx context.Context, id uuid.UUID) error {
	post, err := s.grpcClient.GetPost(ctx, id)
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
	if len(runes) > embeddedBodyCutOff {
		body = string(runes[:embeddedBodyCutOff])
	}
	return title + "\n\n" + body
}

func (s *service) RelatedPosts(ctx context.Context, id uuid.UUID, role, country, city string, limit int) ([]uuid.UUID, error) {
	vector, err := s.milvusClient.FindVector(ctx, id)
	if err != nil || vector == nil {
		return nil, err
	}
	now := time.Now()
	var ids []uuid.UUID
	// the post's vector is the taste: the posts of its nearest vectors, kept and shared with
	// RecommendedPosts. the city's first, then the rest of its country's
	for _, place := range []client.Place{{Country: country, City: city}, {Country: country}} {
		posts, err := s.kmeansPosts(ctx, [][]float32{vector}, place, now)
		if err != nil {
			return nil, err
		}
		for _, post := range posts {
			// the country's include the city's found already
			if post.Role != role || post.Id == id || slices.Contains(ids, post.Id) {
				continue
			}
			ids = append(ids, post.Id)
			if len(ids) == limit {
				return ids, nil
			}
		}
	}
	return ids, nil
}

func (s *service) RecommendedPosts(ctx context.Context, tastes [][]float32, place client.Place, cursor uuid.UUID, limit int) ([]client.ScoredId, error) {
	posts, err := s.kmeansPosts(ctx, tastes, place, time.Now())
	if err != nil {
		return nil, err
	}
	// the list is made again for every page: a cursor whose vectors' posts were searched again since may be gone
	// from it, the list starts over then and the client leaves out what it has
	start := 0
	if cursor != uuid.Nil {
		if i := slices.IndexFunc(posts, func(post client.ScoredId) bool { return post.Id == cursor }); i >= 0 {
			start = i + 1
		}
	}
	return posts[start:min(start+limit, len(posts))], nil
}
