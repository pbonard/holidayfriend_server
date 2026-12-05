package service

import (
	"backend/vector/internal/client"
	"backend/vector/internal/dto"
	"context"
	"encoding/binary"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type fakeEmbedding struct{ text string }

func (e *fakeEmbedding) Embed(_ context.Context, text string) ([]float32, error) {
	e.text = text
	return []float32{0.5}, nil
}

type placeSearch struct {
	vector []float32
	place  client.Place
	limit  int
}

type fakeMilvus struct {
	vector   []float32
	upserted *client.IndexedPost
	deleted  *uuid.UUID
	// SearchPlace's, by the centroid's index: its first number. of a country's search inCountry's, when there are
	byCentroid    map[float32][]client.ScoredId
	inCountry     map[float32][]client.ScoredId
	placeSearches []placeSearch
	// apart from placeSearches: the time a search is since is the request's
	sinces   []time.Time
	placeErr error
}

func (m *fakeMilvus) UpsertPost(_ context.Context, post client.IndexedPost) error {
	m.upserted = &post
	return nil
}

func (m *fakeMilvus) DeletePost(_ context.Context, id uuid.UUID) error {
	m.deleted = &id
	return nil
}

func (m *fakeMilvus) FindVector(context.Context, uuid.UUID) ([]float32, error) { return m.vector, nil }

func (m *fakeMilvus) SearchPlace(_ context.Context, vector []float32, place client.Place, since time.Time, limit int) ([]client.ScoredId, error) {
	m.placeSearches = append(m.placeSearches, placeSearch{vector: vector, place: place, limit: limit})
	m.sinces = append(m.sinces, since)
	if m.placeErr != nil {
		return nil, m.placeErr
	}
	if place.City == "" && m.inCountry != nil {
		return m.inCountry[vector[0]], nil
	}
	return m.byCentroid[vector[0]], nil
}

func (m *fakeMilvus) Close(context.Context) error { return nil }

func ids(n ...byte) []uuid.UUID {
	var out []uuid.UUID
	for _, b := range n {
		out = append(out, uuid.UUID{15: b})
	}
	return out
}

func TestIndexPostEmbedsTheTitleAndTheStartOfTheBody(t *testing.T) {
	post := &dto.Post{
		Id:     uuid.UUID{15: 1},
		Role:   "local",
		Title:  "title",
		Body:   strings.Repeat("한", embeddedBodyCutOff+1),
		Places: []dto.Place{{Country: "KR", City: "Seoul"}},
	}
	embedding := &fakeEmbedding{}
	milvus := &fakeMilvus{}
	require.NoError(t, NewService(&fakeGRPCClient{post: post}, embedding, milvus, &fakeValkey{}).IndexPost(context.Background(), post.Id))

	assert.Equal(t, "title\n\n"+strings.Repeat("한", embeddedBodyCutOff), embedding.text)
	require.NotNil(t, milvus.upserted)
	assert.Equal(t, post.Id, milvus.upserted.Id)
	assert.Equal(t, []string{"KR:Seoul"}, milvus.upserted.Cities)
	assert.Nil(t, milvus.deleted)
}

func TestIndexPostDeletesAPostThatIsGone(t *testing.T) {
	id := uuid.UUID{15: 1}
	milvus := &fakeMilvus{}
	require.NoError(t, NewService(&fakeGRPCClient{}, &fakeEmbedding{}, milvus, &fakeValkey{}).IndexPost(context.Background(), id))

	require.NotNil(t, milvus.deleted)
	assert.Equal(t, id, *milvus.deleted)
	assert.Nil(t, milvus.upserted)
}

func TestRelatedPostsAreNoneWhenThePostIsNotIndexed(t *testing.T) {
	milvus := &fakeMilvus{}
	found, err := NewService(&fakeGRPCClient{}, &fakeEmbedding{}, milvus, &fakeValkey{kmeans: seoulKmeans()}).
		RelatedPosts(context.Background(), uuid.Nil, "local", "KR", "Seoul", 3)
	require.NoError(t, err)
	assert.Empty(t, found)
	assert.Empty(t, milvus.placeSearches)
}

func TestRelatedPostsAreNoneWithoutVectors(t *testing.T) {
	milvus := &fakeMilvus{vector: tastes[0]}
	found, err := NewService(&fakeGRPCClient{}, &fakeEmbedding{}, milvus, &fakeValkey{}).
		RelatedPosts(context.Background(), uuid.Nil, "local", "KR", "Seoul", 3)
	require.NoError(t, err)
	assert.Empty(t, found)
	assert.Empty(t, milvus.placeSearches)
}

// roled is scored of a role
func roled(id byte, score float32, role string) client.ScoredId {
	post := scored(id, score)
	post.Role = role
	return post
}

func TestRelatedPostsOfTheCityAreEnoughOfTheRoleWithoutThePost(t *testing.T) {
	kmeans := &fakeValkey{kmeans: seoulKmeans()}
	milvus := &fakeMilvus{vector: tastes[0], byCentroid: map[float32][]client.ScoredId{
		1: {roled(9, 1, "local"), roled(1, 0.9, "local"), roled(2, 0.8, "traveler"), roled(3, 0.7, "local")},
	}}
	found, err := NewService(&fakeGRPCClient{}, &fakeEmbedding{}, milvus, kmeans).
		RelatedPosts(context.Background(), ids(9)[0], "local", "KR", "Seoul", 2)
	require.NoError(t, err)

	assert.Equal(t, ids(1, 3), found)
	// the post's nearest vectors, shared with RecommendedPosts: the country's aren't needed
	vectors := seoulKmeans().Vectors
	assert.Equal(t, []placeSearch{
		{vector: vectors[0], place: seoul, limit: numberOfPostsPerKmeans},
		{vector: vectors[1], place: seoul, limit: numberOfPostsPerKmeans},
		{vector: vectors[2], place: seoul, limit: numberOfPostsPerKmeans},
	}, milvus.placeSearches)
	assert.Equal(t, savedKmeansPosts{place: seoul, index: 0, posts: milvus.byCentroid[1]}, kmeans.saved[0])
}

func TestRelatedPostsOfTheCountryFillTheRestWithoutTheCitys(t *testing.T) {
	kmeans := &fakeValkey{kmeans: seoulKmeans()}
	milvus := &fakeMilvus{
		vector:     tastes[0],
		byCentroid: map[float32][]client.ScoredId{1: {roled(1, 0.9, "local")}},
		// the country's include the city's
		inCountry: map[float32][]client.ScoredId{1: {roled(1, 0.9, "local"), roled(4, 0.8, "local"), roled(5, 0.7, "traveler")}},
	}
	found, err := NewService(&fakeGRPCClient{}, &fakeEmbedding{}, milvus, kmeans).
		RelatedPosts(context.Background(), uuid.Nil, "local", "KR", "Seoul", 3)
	require.NoError(t, err)

	assert.Equal(t, ids(1, 4), found)
	assert.Equal(t, []client.Place{seoul, korea}, kmeans.asked)
	require.Len(t, milvus.placeSearches, 6)
	assert.Equal(t, korea, milvus.placeSearches[3].place)
	assert.Equal(t, savedKmeansPosts{place: korea, index: 0, posts: milvus.inCountry[1]}, kmeans.saved[3])
}

type failingMilvus struct{ fakeMilvus }

func (m *failingMilvus) FindVector(context.Context, uuid.UUID) ([]float32, error) {
	return nil, errors.New("milvus is away")
}

func TestRelatedPostsFailWithMilvus(t *testing.T) {
	_, err := NewService(&fakeGRPCClient{}, &fakeEmbedding{}, &failingMilvus{}, &fakeValkey{kmeans: seoulKmeans()}).
		RelatedPosts(context.Background(), uuid.Nil, "local", "KR", "Seoul", 3)
	assert.Error(t, err)
}

type savedKmeansPosts struct {
	place client.Place
	index int
	posts []client.ScoredId
}

type fakeValkey struct {
	kmeans  *client.Kmeans
	asked   []client.Place
	kept    map[int][]client.ScoredId
	findErr error
	saved   []savedKmeansPosts
}

func (k *fakeValkey) FindKmeans(_ context.Context, place client.Place) (*client.Kmeans, error) {
	k.asked = append(k.asked, place)
	return k.kmeans, nil
}

// kept by the centroid's index alone
func (k *fakeValkey) FindKmeansPosts(_ context.Context, _ client.Place, index int) ([]client.ScoredId, bool, error) {
	if k.findErr != nil {
		return nil, false, k.findErr
	}
	posts, ok := k.kept[index]
	return posts, ok, nil
}

func (k *fakeValkey) SaveKmeansPosts(_ context.Context, place client.Place, index int, posts []client.ScoredId) error {
	k.saved = append(k.saved, savedKmeansPosts{place: place, index: index, posts: posts})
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
	assert.Equal(t, []savedKmeansPosts{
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
	assert.Equal(t, []savedKmeansPosts{{place: seoul, index: 1, posts: milvus.byCentroid[2]}}, kmeans.saved)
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
