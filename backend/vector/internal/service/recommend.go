package service

import (
	"backend/vector/internal/client"
	"cmp"
	"context"
	"encoding/binary"
	"log/slog"
	"math"
	"slices"
	"time"

	"github.com/google/uuid"
)

// numberOfRecommendedKmeans is how many of the place's centroids, the nearest the person's tastes, the posts are found by
const numberOfRecommendedKmeans = 3

// numberOfPostsPerKmeans is how many posts a centroid's search finds and keeps, whatever a request's limit: the grpc
// controller's maxLimit, so any request is served from what's kept
const numberOfPostsPerKmeans = 100

// cosineWeight and freshnessWeight blend a post's score: how alike it is to its centroid, and how new it is
const (
	cosineWeight    = 0.65
	freshnessWeight = 0.35
)

// a post's freshness falls to 1/e in as many days: a local's tips stay good for longer than a traveler's trip
const (
	localTauDays    = 60.0
	travelerTauDays = 14.0
)

// recentDays is how old a post is recommended at most: the window the centroids are made of, airflow/kmeans/'s
// KMEANS_RECENT_DAYS
const recentDays = 180

func (s *service) RecommendedPosts(ctx context.Context, tastes [][]float32, place client.Place, cursor uuid.UUID, limit int) ([]client.ScoredId, error) {
	kmeans, err := s.valkeyClient.FindKmeans(ctx, place)
	if err != nil || kmeans == nil {
		return nil, err
	}
	// the one time of the request: the posts searched since its window, and how fresh each is
	now := time.Now()
	since := now.AddDate(0, 0, -recentDays)
	best := map[uuid.UUID]client.ScoredId{}
	for _, index := range nearestKmeanIndexes(tastes, kmeans.Centroids, numberOfRecommendedKmeans) {
		// the posts kept for the centroid, or found in milvus and kept when there are none. valkey that fails is asked
		// of milvus instead, a recommendation needn't wait for it
		posts, found, err := s.valkeyClient.FindRecommended(ctx, kmeans.Place, index)
		if err != nil {
			slog.Warn("fail to read a centroid's posts, searching them", "err", err, "place", kmeans.Place, "index", index)
		}
		if !found {
			posts, err = s.milvusClient.SearchPlace(ctx, kmeans.Centroids[index], kmeans.Place, since, numberOfPostsPerKmeans)
			if err != nil {
				return nil, err
			}
			if err := s.valkeyClient.SaveRecommended(ctx, kmeans.Place, index, posts); err != nil {
				slog.Warn("fail to keep a centroid's posts", "err", err, "place", kmeans.Place, "index", index)
			}
		}
		// a post near two of the centroids counts by the nearer
		for _, post := range posts {
			if kept, ok := best[post.Id]; !ok || post.Score > kept.Score {
				best[post.Id] = post
			}
		}
	}
	// blended now and not kept: a post's freshness changes as it gets older
	merged := make([]client.ScoredId, 0, len(best))
	for _, post := range best {
		post.Score = blendedScore(post, now)
		merged = append(merged, post)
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

// blendedScore is the post's cosine similarity and its freshness, by cosineWeight and freshnessWeight. freshness is 1
// for a post made now, toward 0 the older it is, by its role's tau. its age is its id's: a v7 starts with the
// millisecond it was made, and every post id is one
func blendedScore(post client.ScoredId, now time.Time) float32 {
	made := time.UnixMilli(int64(binary.BigEndian.Uint64(post.Id[:8]) >> 16))
	// a clock behind the one that made the id is no older than now
	ageDays := max(now.Sub(made).Hours()/24, 0)
	tau := travelerTauDays
	if post.Role == "local" {
		tau = localTauDays
	}
	freshness := math.Exp(-ageDays / tau)
	return float32(cosineWeight*float64(post.Score) + freshnessWeight*freshness)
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
