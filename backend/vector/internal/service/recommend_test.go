package service

import (
	"backend/vector/internal/client"
	"context"
	"encoding/binary"
	"errors"
	"math"
	"testing"
	"time"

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

// kept by the centroid's index alone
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

// idsOf the posts, in their order: their scores are blended with how new they are
func idsOf(posts []client.ScoredId) []uuid.UUID {
	var found []uuid.UUID
	for _, post := range posts {
		found = append(found, post.Id)
	}
	return found
}

// v7At is the v7 id of the millisecond, n its last byte
func v7At(at time.Time, n byte) uuid.UUID {
	var id uuid.UUID
	binary.BigEndian.PutUint64(id[:8], uint64(at.UnixMilli())<<16)
	id[6] = 0x70
	id[8] = 0x80
	id[15] = n
	return id
}

func scored(id byte, score float32) client.ScoredId {
	return client.ScoredId{Id: ids(id)[0], Score: score}
}

// centroid i is i+1 first, then the direction: SearchPlace's fake finds a centroid's posts by its first number
func centroid(index int, direction ...float32) []float32 {
	return append([]float32{float32(index + 1)}, direction...)
}

var (
	seoul = client.Place{Country: "KR", City: "Seoul"}
	korea = client.Place{Country: "KR"}
)

// four vectors along the axes, a taste on the first and one between the second and the third, nearer the third
func seoulKmeans() *client.Kmeans {
	return &client.Kmeans{Place: seoul, Vectors: [][]float32{
		centroid(0, 1, 0, 0),
		centroid(1, 0, 1, 0),
		centroid(2, 0, 0, 1),
		centroid(3, -1, 0, 0),
	}}
}

var tastes = [][]float32{{0, 1, 0, 0}, {0, 0, 0.6, 0.8}}

func TestNearestVectorsAreAsNearAsTheirNearestTaste(t *testing.T) {
	vectors := [][]float32{{1, 0, 0}, {0, 1, 0}, {0, 0, 1}, {-1, 0, 0}}
	tastes := [][]float32{{1, 0, 0}, {0, 0.6, 0.8}}
	assert.Equal(t, []int{0, 2, 1}, nearestKmeanIndexes(tastes, vectors, 3))
	assert.Equal(t, []int{0}, nearestKmeanIndexes(tastes, vectors, 1))
	assert.Equal(t, []int{0, 2, 1, 3}, nearestKmeanIndexes(tastes, vectors, 10))
}

func TestRecommendedPostsAreNoneWithoutVectors(t *testing.T) {
	kmeans, milvus := &fakeValkey{}, &fakeMilvus{}
	found, err := NewService(&fakeGRPCClient{}, &fakeEmbedding{}, milvus, kmeans).
		RecommendedPosts(context.Background(), tastes, seoul, uuid.Nil, 10)
	require.NoError(t, err)
	assert.Empty(t, found)
	assert.Equal(t, []client.Place{seoul}, kmeans.asked)
	assert.Empty(t, milvus.placeSearches)
}

func TestRecommendedPostsSearchTheNearestVectorsAndKeepWhatTheyFind(t *testing.T) {
	// the country's when the city has none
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
	assert.Equal(t, ids(1, 2, 3), idsOf(found))
	// with the country's vectors, in the city alone: searched where the posts are asked of, not where the
	// vectors are from
	vectors := seoulKmeans().Vectors
	assert.Equal(t, []placeSearch{
		{vector: vectors[0], place: seoul, limit: numberOfPostsPerKmeans},
		{vector: vectors[2], place: seoul, limit: numberOfPostsPerKmeans},
		{vector: vectors[1], place: seoul, limit: numberOfPostsPerKmeans},
	}, milvus.placeSearches)
	assert.Equal(t, []savedRecommended{
		{place: seoul, index: 0, posts: milvus.byCentroid[1]},
		{place: seoul, index: 2, posts: milvus.byCentroid[3]},
		{place: seoul, index: 1, posts: milvus.byCentroid[2]},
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

	assert.Equal(t, ids(1, 3), idsOf(found))
	// the second centroid's only
	assert.Equal(t, []placeSearch{
		{vector: seoulKmeans().Vectors[1], place: seoul, limit: numberOfPostsPerKmeans},
	}, milvus.placeSearches)
	assert.Equal(t, []savedRecommended{{place: seoul, index: 1, posts: milvus.byCentroid[2]}}, kmeans.saved)
}

func TestRecommendedPostsAreSearchedWhenValkeyFails(t *testing.T) {
	kmeans := &fakeValkey{kmeans: seoulKmeans(), findErr: errors.New("valkey is away")}
	milvus := &fakeMilvus{byCentroid: map[float32][]client.ScoredId{1: {scored(1, 0.9)}}}
	found, err := NewService(&fakeGRPCClient{}, &fakeEmbedding{}, milvus, kmeans).
		RecommendedPosts(context.Background(), tastes, seoul, uuid.Nil, 10)
	require.NoError(t, err)
	assert.Equal(t, ids(1), idsOf(found))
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
	assert.Equal(t, ids(3, 4), idsOf(found))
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
	assert.Equal(t, ids(1, 2), idsOf(found))
}

// the posts of these are of cosine 0: their blended score is their freshness, by its weight
func TestFreshnessFallsToOneOverEInItsRolesTau(t *testing.T) {
	now := time.Date(2026, 12, 5, 0, 0, 0, 0, time.UTC)
	day := 24 * time.Hour
	assert.InDelta(t, freshnessWeight, blendedScore(client.ScoredId{Id: v7At(now, 1), Role: "traveler"}, now), 1e-6)
	assert.InDelta(t, freshnessWeight*math.Exp(-1), blendedScore(client.ScoredId{Id: v7At(now.Add(-travelerTauDays*day), 1), Role: "traveler"}, now), 1e-6)
	assert.InDelta(t, freshnessWeight*math.Exp(-1), blendedScore(client.ScoredId{Id: v7At(now.Add(-localTauDays*day), 1), Role: "local"}, now), 1e-6)
	// a role that's neither fades as a traveler's
	assert.InDelta(t, freshnessWeight*math.Exp(-1), blendedScore(client.ScoredId{Id: v7At(now.Add(-travelerTauDays*day), 1)}, now), 1e-6)
}

func TestFreshnessOfAPostFromAheadOfTheClockIsWhole(t *testing.T) {
	now := time.Date(2026, 12, 5, 0, 0, 0, 0, time.UTC)
	assert.InDelta(t, freshnessWeight, blendedScore(client.ScoredId{Id: v7At(now.Add(time.Minute), 1)}, now), 1e-6)
}

func TestBlendedScoreIsCosineAndFreshnessByTheirWeights(t *testing.T) {
	now := time.Date(2026, 12, 5, 0, 0, 0, 0, time.UTC)
	post := client.ScoredId{Id: v7At(now, 1), Score: 0.5, Role: "local"}
	assert.InDelta(t, cosineWeight*0.5+freshnessWeight*1, blendedScore(post, now), 1e-6)
}

func TestRecommendedPostsRankANewPostAboveAnOldOneALittleMoreAlike(t *testing.T) {
	now := time.Now()
	fresh := client.ScoredId{Id: v7At(now, 1), Score: 0.6, Role: "traveler"}
	old := client.ScoredId{Id: v7At(now.Add(-90*24*time.Hour), 2), Score: 0.7, Role: "traveler"}
	milvus := &fakeMilvus{byCentroid: map[float32][]client.ScoredId{1: {old, fresh}}}
	found, err := pagedService(milvus).RecommendedPosts(context.Background(), tastes, seoul, uuid.Nil, 10)
	require.NoError(t, err)
	assert.Equal(t, []uuid.UUID{fresh.Id, old.Id}, idsOf(found))
}

func TestRecommendedPostsBlendTheNearerVectorsCosine(t *testing.T) {
	now := time.Now()
	id := v7At(now, 1)
	milvus := &fakeMilvus{byCentroid: map[float32][]client.ScoredId{
		1: {{Id: id, Score: 0.4, Role: "local"}},
		3: {{Id: id, Score: 0.8, Role: "local"}},
	}}
	found, err := pagedService(milvus).RecommendedPosts(context.Background(), tastes, seoul, uuid.Nil, 10)
	require.NoError(t, err)
	require.Len(t, found, 1)
	assert.InDelta(t, blendedScore(client.ScoredId{Id: id, Score: 0.8, Role: "local"}, now), found[0].Score, 1e-4)
}

func TestRecommendedPostsAreSearchedSinceTheRecentDays(t *testing.T) {
	milvus := &fakeMilvus{}
	before := time.Now()
	_, err := pagedService(milvus).RecommendedPosts(context.Background(), tastes, seoul, uuid.Nil, 10)
	require.NoError(t, err)
	require.Len(t, milvus.sinces, 3)
	for _, since := range milvus.sinces {
		assert.WithinDuration(t, before.AddDate(0, 0, -recentDays), since, time.Minute)
	}
}

func TestRecommendedPostsWithGlobalVectorsAreOfThePlaceAlone(t *testing.T) {
	kmeans := &fakeValkey{kmeans: seoulKmeans()}
	kmeans.kmeans.Place = client.Place{}
	milvus := &fakeMilvus{}
	_, err := NewService(&fakeGRPCClient{}, &fakeEmbedding{}, milvus, kmeans).
		RecommendedPosts(context.Background(), tastes, seoul, uuid.Nil, 10)
	require.NoError(t, err)
	require.Len(t, milvus.placeSearches, 3)
	for _, search := range milvus.placeSearches {
		assert.Equal(t, seoul, search.place)
	}
}
