package service

import (
	"backend/vector/internal/dto"
	"context"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestUpdateTasteAppliesThePostsVector(t *testing.T) {
	userId, eventId, postId := uuid.UUID{15: 1}, uuid.UUID{15: 2}, uuid.UUID{15: 3}
	profiles := &fakeProfileClient{}
	milvus := &fakeMilvus{vector: []float32{0.6, 0.8}}
	require.NoError(t, NewService(&fakePostClient{}, profiles, &fakeEmbedding{}, milvus).UpdateTaste(context.Background(), userId, dto.UserTasteEvent{EventId: eventId, Id: postId, IdType: dto.IdTypePost, Weight: 0.7}))

	assert.Equal(t, []appliedTaste{{userId: userId, eventId: eventId, postVector: []float32{0.6, 0.8}, weight: 0.7}}, profiles.applied)
}

func TestUpdateTasteFailsOfAPostNotIndexedYet(t *testing.T) {
	profiles := &fakeProfileClient{}
	posts := &fakePostClient{post: &dto.Post{Id: uuid.UUID{15: 3}}}
	err := NewService(posts, profiles, &fakeEmbedding{}, &fakeMilvus{}).UpdateTaste(context.Background(), uuid.UUID{15: 1}, dto.UserTasteEvent{EventId: uuid.UUID{15: 2}, Id: uuid.UUID{15: 3}, IdType: dto.IdTypePost, Weight: 0.7})
	assert.ErrorIs(t, err, errNotIndexedYet)
	assert.Empty(t, profiles.applied)
}

func TestUpdateTasteDropsAPostThatIsGone(t *testing.T) {
	profiles := &fakeProfileClient{}
	err := NewService(&fakePostClient{}, profiles, &fakeEmbedding{}, &fakeMilvus{}).UpdateTaste(context.Background(), uuid.UUID{15: 1}, dto.UserTasteEvent{EventId: uuid.UUID{15: 2}, Id: uuid.UUID{15: 3}, IdType: dto.IdTypePost, Weight: 0.7})
	assert.NoError(t, err)
	assert.Empty(t, profiles.applied)
}

func TestUpdateTasteHandsAProfileToHolidayfriendServer(t *testing.T) {
	userId, eventId, profileUserId := uuid.UUID{15: 1}, uuid.UUID{15: 2}, uuid.UUID{15: 4}
	profiles, milvus := &fakeProfileClient{}, &fakeMilvus{}
	event := dto.UserTasteEvent{EventId: eventId, Id: profileUserId, IdType: dto.IdTypeProfile, Weight: 1}
	require.NoError(t, NewService(&fakePostClient{}, profiles, &fakeEmbedding{}, milvus).UpdateTaste(context.Background(), userId, event))

	assert.Equal(t, []appliedTaste{{userId: userId, eventId: eventId, profileUserId: profileUserId, weight: 1}}, profiles.applied)
}
