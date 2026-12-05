package service

import (
	"backend/vector/internal/client"
	"cmp"
	"context"
	"log/slog"
	"math"
	"slices"

	"github.com/google/uuid"
)

// numberOfRecommendedKmeans is how many of the place's centroids, the nearest the person's tastes, the posts are found by
const numberOfRecommendedKmeans = 3

// numberOfPostsPerKmeans is how many posts a centroid's search finds and keeps, whatever a request's limit: the grpc
// controller's maxLimit, so any request is served from what's kept
const numberOfPostsPerKmeans = 100

func (s *service) RecommendedPosts(ctx context.Context, tastes [][]float32, place client.Place, cursor uuid.UUID, limit int) ([]client.ScoredId, error) {
	kmeans, err := s.valkeyClient.FindKmeans(ctx, place)
	if err != nil || kmeans == nil {
		return nil, err
	}
	best := map[[16]byte]float32{}
	for _, index := range nearestKmeanIndexes(tastes, kmeans.Centroids, numberOfRecommendedKmeans) {
		// the posts kept for the centroid, or found in milvus and kept when there are none. valkey that fails is asked
		// of milvus instead, a recommendation needn't wait for it
		posts, found, err := s.valkeyClient.FindRecommended(ctx, kmeans.Place, index)
		if err != nil {
			slog.Warn("fail to read a centroid's posts, searching them", "err", err, "place", kmeans.Place, "index", index)
		}
		if !found {
			posts, err = s.milvusClient.SearchPlace(ctx, kmeans.Centroids[index], kmeans.Place, numberOfPostsPerKmeans)
			if err != nil {
				return nil, err
			}
			if err := s.valkeyClient.SaveRecommended(ctx, kmeans.Place, index, posts); err != nil {
				slog.Warn("fail to keep a centroid's posts", "err", err, "place", kmeans.Place, "index", index)
			}
		}
		// a post near two of the centroids counts by the nearer
		for _, post := range posts {
			if score, ok := best[post.Id]; !ok || post.Score > score {
				best[post.Id] = post.Score
			}
		}
	}
	merged := make([]client.ScoredId, 0, len(best))
	for id, score := range best {
		merged = append(merged, client.ScoredId{Id: id, Score: score})
	}
	slices.SortFunc(merged, func(a, b client.ScoredId) int {
		// the higher first, by id after so the same posts come in the same order
		return cmp.Or(cmp.Compare(b.Score, a.Score), slices.Compare(a.Id[:], b.Id[:]))
	})
	// the list is made again for every page: a cursor whose centroids' posts were searched again since may be gone
	// from it, the list starts over then and the client leaves out what it has
	start := 0
	if cursor != uuid.Nil {
		if i := slices.IndexFunc(merged, func(post client.ScoredId) bool { return post.Id == cursor }); i >= 0 {
			start = i + 1
		}
	}
	return merged[start:min(start+limit, len(merged))], nil
}

// nearestKmeanIndexes is the indexes of the n centroids nearest any of the tastes, the nearest first: a centroid is as
// near as its nearest taste. all of them when there are n or fewer
func nearestKmeanIndexes(tastes, centroids [][]float32, n int) []int {
	similarities := make([]float32, len(centroids))
	indexes := make([]int, len(centroids))
	for i, centroid := range centroids {
		indexes[i] = i
		similarities[i] = float32(math.Inf(-1))
		for _, taste := range tastes {
			similarities[i] = max(similarities[i], dot(taste, centroid))
		}
	}
	slices.SortStableFunc(indexes, func(a, b int) int {
		return cmp.Compare(similarities[b], similarities[a])
	})
	return indexes[:min(n, len(indexes))]
}

// dot of two vectors of length 1 is their cosine similarity
func dot(a, b []float32) float32 {
	var sum float64
	for i := range min(len(a), len(b)) {
		sum += float64(a[i]) * float64(b[i])
	}
	return float32(sum)
}
