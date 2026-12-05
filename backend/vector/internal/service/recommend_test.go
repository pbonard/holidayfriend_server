package service

import (
	"backend/vector/internal/client"
	"context"
	"errors"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type savedRecommended struct {
	place client.Place
	index int
	posts []client.ScoredId
}

type fakeValkey struct {
	kmeans  *client.Kmeans
	asked   []client.Place
	kept    map[int][]client.ScoredId
	findErr error
	saved   []savedRecommended
}

func (k *fakeValkey) FindKmeans(_ context.Context, place client.Place) (*client.Kmeans, error) {
	k.asked = append(k.asked, place)
	return k.kmeans, nil
}

func (k *fakeValkey) FindRecommended(_ context.Context, _ client.Place, index int) ([]client.ScoredId, bool, error) {
	if k.findErr != nil {
		return nil, false, k.findErr
	}
	posts, ok := k.kept[index]
	return posts, ok, nil
}

func (k *fakeValkey) SaveRecommended(_ context.Context, place client.Place, index int, posts []client.ScoredId) error {
	k.saved = append(k.saved, savedRecommended{place: place, index: index, posts: posts})
	return nil
}

func (k *fakeValkey) Close() {}

func scored(id byte, score float32) client.ScoredId {
	return client.ScoredId{Id: ids(id)[0], Score: score}
}

// centroid i is i+1 first, then the direction: SearchPlace's fake finds a centroid's posts by its first number
func centroid(index int, direction ...float32) []float32 {
	return append([]float32{float32(index + 1)}, direction...)
}

var seoul = client.Place{Country: "KR", City: "Seoul"}

// four centroids along the axes, a taste on the first and one between the second and the third, nearer the third
func seoulKmeans() *client.Kmeans {
	return &client.Kmeans{Place: seoul, Centroids: [][]float32{
		centroid(0, 1, 0, 0),
		centroid(1, 0, 1, 0),
		centroid(2, 0, 0, 1),
		centroid(3, -1, 0, 0),
	}}
}

var tastes = [][]float32{{0, 1, 0, 0}, {0, 0, 0.6, 0.8}}

func TestNearestCentroidsAreAsNearAsTheirNearestTaste(t *testing.T) {
	centroids := [][]float32{{1, 0, 0}, {0, 1, 0}, {0, 0, 1}, {-1, 0, 0}}
	tastes := [][]float32{{1, 0, 0}, {0, 0.6, 0.8}}
	assert.Equal(t, []int{0, 2, 1}, nearestKmeanIndexes(tastes, centroids, 3))
	assert.Equal(t, []int{0}, nearestKmeanIndexes(tastes, centroids, 1))
	assert.Equal(t, []int{0, 2, 1, 3}, nearestKmeanIndexes(tastes, centroids, 10))
}

func TestRecommendedPostsAreNoneWithoutCentroids(t *testing.T) {
	kmeans, milvus := &fakeValkey{}, &fakeMilvus{}
	found, err := NewService(&fakeGRPCClient{}, &fakeEmbedding{}, milvus, kmeans).
		RecommendedPosts(context.Background(), tastes, seoul, uuid.Nil, 10)
	require.NoError(t, err)
	assert.Empty(t, found)
	assert.Equal(t, []client.Place{seoul}, kmeans.asked)
	assert.Empty(t, milvus.placeSearches)
}

func TestRecommendedPostsSearchTheNearestCentroidsAndKeepWhatTheyFind(t *testing.T) {
	// the country's when the city has none
	korea := client.Place{Country: "KR"}
	kmeans := &fakeValkey{kmeans: seoulKmeans()}
	kmeans.kmeans.Place = korea
	milvus := &fakeMilvus{byCentroid: map[float32][]client.ScoredId{
		1: {scored(1, 0.9), scored(2, 0.5)},
		2: {scored(3, 0.7)},
		3: {scored(2, 0.8), scored(4, 0.4)},
		4: {scored(5, 1)},
	}}
	found, err := NewService(&fakeGRPCClient{}, &fakeEmbedding{}, milvus, kmeans).
		RecommendedPosts(context.Background(), tastes, seoul, uuid.Nil, 3)
	require.NoError(t, err)

	// post 2 by the nearer of its two, then the limit. the fourth centroid's isn't searched
	assert.Equal(t, []client.ScoredId{scored(1, 0.9), scored(2, 0.8), scored(3, 0.7)}, found)
	centroids := seoulKmeans().Centroids
	assert.Equal(t, []placeSearch{
		{vector: centroids[0], place: korea, limit: numberOfPostsPerKmeans},
		{vector: centroids[2], place: korea, limit: numberOfPostsPerKmeans},
		{vector: centroids[1], place: korea, limit: numberOfPostsPerKmeans},
	}, milvus.placeSearches)
	assert.Equal(t, []savedRecommended{
		{place: korea, index: 0, posts: milvus.byCentroid[1]},
		{place: korea, index: 2, posts: milvus.byCentroid[3]},
		{place: korea, index: 1, posts: milvus.byCentroid[2]},
	}, kmeans.saved)
}

func TestRecommendedPostsOfACentroidKeptAreNotSearched(t *testing.T) {
	kmeans := &fakeValkey{kmeans: seoulKmeans(), kept: map[int][]client.ScoredId{
		0: {scored(1, 0.9)},
		// found nothing, kept as that
		2: {},
	}}
	milvus := &fakeMilvus{byCentroid: map[float32][]client.ScoredId{2: {scored(3, 0.7)}}}
	found, err := NewService(&fakeGRPCClient{}, &fakeEmbedding{}, milvus, kmeans).
		RecommendedPosts(context.Background(), tastes, seoul, uuid.Nil, 10)
	require.NoError(t, err)

	assert.Equal(t, []client.ScoredId{scored(1, 0.9), scored(3, 0.7)}, found)
	require.Len(t, milvus.placeSearches, 1)
	assert.Equal(t, seoulKmeans().Centroids[1], milvus.placeSearches[0].vector)
	assert.Equal(t, []savedRecommended{{place: seoul, index: 1, posts: milvus.byCentroid[2]}}, kmeans.saved)
}

func TestRecommendedPostsAreSearchedWhenValkeyFails(t *testing.T) {
	kmeans := &fakeValkey{kmeans: seoulKmeans(), findErr: errors.New("valkey is away")}
	milvus := &fakeMilvus{byCentroid: map[float32][]client.ScoredId{1: {scored(1, 0.9)}}}
	found, err := NewService(&fakeGRPCClient{}, &fakeEmbedding{}, milvus, kmeans).
		RecommendedPosts(context.Background(), tastes, seoul, uuid.Nil, 10)
	require.NoError(t, err)
	assert.Equal(t, []client.ScoredId{scored(1, 0.9)}, found)
	assert.Len(t, milvus.placeSearches, 3)
}

func TestRecommendedPostsFailWithMilvus(t *testing.T) {
	kmeans := &fakeValkey{kmeans: seoulKmeans()}
	milvus := &fakeMilvus{placeErr: errors.New("milvus is away")}
	_, err := NewService(&fakeGRPCClient{}, &fakeEmbedding{}, milvus, kmeans).
		RecommendedPosts(context.Background(), tastes, seoul, uuid.Nil, 10)
	assert.Error(t, err)
	assert.Empty(t, kmeans.saved)
}

func pagedService(milvus *fakeMilvus) Service {
	return NewService(&fakeGRPCClient{}, &fakeEmbedding{}, milvus, &fakeValkey{kmeans: seoulKmeans()})
}

var pagedMilvus = map[float32][]client.ScoredId{
	1: {scored(1, 0.9), scored(2, 0.8)},
	3: {scored(3, 0.7), scored(4, 0.6)},
	2: {scored(5, 0.5)},
}

func TestRecommendedPostsAfterTheCursorComeNext(t *testing.T) {
	found, err := pagedService(&fakeMilvus{byCentroid: pagedMilvus}).
		RecommendedPosts(context.Background(), tastes, seoul, ids(2)[0], 2)
	require.NoError(t, err)
	assert.Equal(t, []client.ScoredId{scored(3, 0.7), scored(4, 0.6)}, found)
}

func TestRecommendedPostsAfterTheLastAreNone(t *testing.T) {
	found, err := pagedService(&fakeMilvus{byCentroid: pagedMilvus}).
		RecommendedPosts(context.Background(), tastes, seoul, ids(5)[0], 2)
	require.NoError(t, err)
	assert.Empty(t, found)
}

func TestRecommendedPostsStartOverOfACursorNoLongerInTheList(t *testing.T) {
	found, err := pagedService(&fakeMilvus{byCentroid: pagedMilvus}).
		RecommendedPosts(context.Background(), tastes, seoul, ids(9)[0], 2)
	require.NoError(t, err)
	assert.Equal(t, []client.ScoredId{scored(1, 0.9), scored(2, 0.8)}, found)
}
