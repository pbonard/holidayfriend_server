package service

import (
	"backend/vector/internal/dto"
	"context"
	"errors"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type savedTaste struct {
	userId uuid.UUID
	slot   uint32
	vector []float32
	weight float32
}

type deletedTaste struct {
	userId uuid.UUID
	slot   uint32
}

type appliedTaste struct {
	userId, eventId uuid.UUID
	postVector      []float32
	profileUserId   uuid.UUID
	weight          float32
}

type fakeGRPCClient struct {
	post    *dto.Post
	profile *dto.Profile
	applied []appliedTaste
	saved   []savedTaste
	deleted []deletedTaste
}

func (c *fakeGRPCClient) GetPost(context.Context, uuid.UUID) (*dto.Post, error) {
	return c.post, nil
}

func (c *fakeGRPCClient) Close() error { return nil }

func (c *fakeGRPCClient) GetProfile(context.Context, uuid.UUID) (*dto.Profile, error) {
	return c.profile, nil
}

func (c *fakeGRPCClient) ApplyTaste(_ context.Context, userId, eventId uuid.UUID, postVector []float32, weight float32) error {
	c.applied = append(c.applied, appliedTaste{userId: userId, eventId: eventId, postVector: postVector, weight: weight})
	return nil
}

func (c *fakeGRPCClient) ApplyProfileTaste(_ context.Context, userId, eventId, profileUserId uuid.UUID, weight float32) error {
	c.applied = append(c.applied, appliedTaste{userId: userId, eventId: eventId, profileUserId: profileUserId, weight: weight})
	return nil
}

func (c *fakeGRPCClient) SaveTaste(_ context.Context, userId uuid.UUID, slot uint32, vector []float32, weight float32) error {
	c.saved = append(c.saved, savedTaste{userId, slot, vector, weight})
	return nil
}

func (c *fakeGRPCClient) DeleteTaste(_ context.Context, userId uuid.UUID, slot uint32) error {
	c.deleted = append(c.deleted, deletedTaste{userId, slot})
	return nil
}

func TestIndexProfileEmbedsTheAnsweredFieldsAsSlot0(t *testing.T) {
	userId := uuid.UUID{15: 1}
	profiles := &fakeGRPCClient{profile: &dto.Profile{
		AboutMe:          "I cook",
		Languages:        "Korean, English",
		Obsession:        "  ",
		LocalSpot:        "Mangwon market",
		DreamDestination: "Lisbon",
		FunFact:          "I have a cat",
	}}
	embedding := &fakeEmbedding{}
	require.NoError(t, NewService(profiles, embedding, &fakeMilvus{}, &fakeValkey{}).IndexProfile(context.Background(), userId))

	assert.Equal(t, "About me: I cook\n"+
		"Languages I speak: Korean, English\n"+
		"My favorite local spot: Mangwon market\n"+
		"Where I've always wanted to go: Lisbon\n"+
		"My fun fact: I have a cat", embedding.text)
	assert.Equal(t, []savedTaste{{userId: userId, slot: 0, vector: []float32{0.5}, weight: 1.0}}, profiles.saved)
	assert.Empty(t, profiles.deleted)
}

func TestIndexProfileDeletesSlot0OfAProfileWithNothingAnswered(t *testing.T) {
	userId := uuid.UUID{15: 1}
	profiles := &fakeGRPCClient{profile: &dto.Profile{}}
	embedding := &fakeEmbedding{}
	require.NoError(t, NewService(profiles, embedding, &fakeMilvus{}, &fakeValkey{}).IndexProfile(context.Background(), userId))

	assert.Equal(t, []deletedTaste{{userId: userId, slot: 0}}, profiles.deleted)
	assert.Empty(t, profiles.saved)
	assert.Empty(t, embedding.text)
}

func TestIndexProfileDeletesSlot0OfAProfileThatIsGone(t *testing.T) {
	userId := uuid.UUID{15: 1}
	profiles := &fakeGRPCClient{}
	require.NoError(t, NewService(profiles, &fakeEmbedding{}, &fakeMilvus{}, &fakeValkey{}).IndexProfile(context.Background(), userId))

	assert.Equal(t, []deletedTaste{{userId: userId, slot: 0}}, profiles.deleted)
	assert.Empty(t, profiles.saved)
}

type failingEmbedding struct{}

func (failingEmbedding) Embed(context.Context, string) ([]float32, error) {
	return nil, errors.New("embedding is away")
}

func TestIndexProfileFailsWithTheEmbeddingAndSavesNothing(t *testing.T) {
	profiles := &fakeGRPCClient{profile: &dto.Profile{AboutMe: "I cook"}}
	err := NewService(profiles, failingEmbedding{}, &fakeMilvus{}, &fakeValkey{}).IndexProfile(context.Background(), uuid.UUID{15: 1})
	assert.Error(t, err)
	assert.Empty(t, profiles.saved)
	assert.Empty(t, profiles.deleted)
}
