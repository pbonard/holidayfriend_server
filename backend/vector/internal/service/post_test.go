package service

import (
	"backend/vector/internal/client"
	"backend/vector/internal/dto"
	"context"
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

type search struct {
	city  string
	limit int
}

type placeSearch struct {
	vector []float32
	place  client.Place
	limit  int
}

type fakeMilvus struct {
	vector   []float32
	byCity   map[string][]uuid.UUID
	searches []search
	upserted *client.IndexedPost
	deleted  *uuid.UUID
	// SearchPlace's, by the centroid's index: its first number
	byCentroid    map[float32][]client.ScoredId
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

func (m *fakeMilvus) SearchRelated(_ context.Context, relatedTo client.Related, _ uuid.UUID, limit int) ([]uuid.UUID, error) {
	m.searches = append(m.searches, search{city: relatedTo.City, limit: limit})
	ids := m.byCity[relatedTo.City]
	if len(ids) > limit {
		ids = ids[:limit]
	}
	return copyIds(ids), nil
}

func (m *fakeMilvus) SearchPlace(_ context.Context, vector []float32, place client.Place, since time.Time, limit int) ([]client.ScoredId, error) {
	m.placeSearches = append(m.placeSearches, placeSearch{vector: vector, place: place, limit: limit})
	m.sinces = append(m.sinces, since)
	if m.placeErr != nil {
		return nil, m.placeErr
	}
	return m.byCentroid[vector[0]], nil
}

func (m *fakeMilvus) Close(context.Context) error { return nil }

func copyIds(ids []uuid.UUID) []uuid.UUID { return append([]uuid.UUID(nil), ids...) }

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
		Body:   strings.Repeat("한", embeddedBody+1),
		Places: []dto.Place{{Country: "KR", City: "Seoul"}},
	}
	embedding := &fakeEmbedding{}
	milvus := &fakeMilvus{}
	require.NoError(t, NewService(&fakeGRPCClient{post: post}, embedding, milvus, &fakeValkey{}).IndexPost(context.Background(), post.Id))

	assert.Equal(t, "title\n\n"+strings.Repeat("한", embeddedBody), embedding.text)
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
	found, err := NewService(&fakeGRPCClient{}, &fakeEmbedding{}, milvus, &fakeValkey{}).
		RelatedPosts(context.Background(), uuid.Nil, "local", "KR", "Seoul", 3)
	require.NoError(t, err)
	assert.Empty(t, found)
	assert.Empty(t, milvus.searches)
}

func TestRelatedPostsOfTheCityAreEnough(t *testing.T) {
	milvus := &fakeMilvus{vector: []float32{0.5}, byCity: map[string][]uuid.UUID{"Seoul": ids(1, 2, 3)}}
	found, err := NewService(&fakeGRPCClient{}, &fakeEmbedding{}, milvus, &fakeValkey{}).
		RelatedPosts(context.Background(), uuid.Nil, "local", "KR", "Seoul", 3)
	require.NoError(t, err)
	assert.Equal(t, ids(1, 2, 3), found)
	assert.Equal(t, []search{{city: "Seoul", limit: 3}}, milvus.searches)
}

func TestRelatedPostsOfTheCountryFillTheRestWithoutTheCitys(t *testing.T) {
	milvus := &fakeMilvus{vector: []float32{0.5}, byCity: map[string][]uuid.UUID{
		"Seoul": ids(1),
		// the country's include the city's
		"": ids(2, 1, 3, 4),
	}}
	found, err := NewService(&fakeGRPCClient{}, &fakeEmbedding{}, milvus, &fakeValkey{}).
		RelatedPosts(context.Background(), uuid.Nil, "local", "KR", "Seoul", 3)
	require.NoError(t, err)
	assert.Equal(t, ids(1, 2, 3), found)
	assert.Equal(t, []search{{city: "Seoul", limit: 3}, {city: "", limit: 3}}, milvus.searches)
}

type failingMilvus struct{ fakeMilvus }

func (m *failingMilvus) FindVector(context.Context, uuid.UUID) ([]float32, error) {
	return nil, errors.New("milvus is away")
}

func TestRelatedPostsFailWithMilvus(t *testing.T) {
	_, err := NewService(&fakeGRPCClient{}, &fakeEmbedding{}, &failingMilvus{}, &fakeValkey{}).
		RelatedPosts(context.Background(), uuid.Nil, "local", "KR", "Seoul", 3)
	assert.Error(t, err)
}
