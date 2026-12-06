package consumer

import (
	"backend/common"
	"backend/vector/internal/client"
	"backend/vector/internal/dto"
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/IBM/sarama"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type fakeService struct {
	indexed         []uuid.UUID
	indexedProfiles []uuid.UUID
	updatedTastes   []updatedTaste
	err             error
}

func (s *fakeService) IndexPost(_ context.Context, id uuid.UUID) error {
	s.indexed = append(s.indexed, id)
	return s.err
}

func (s *fakeService) IndexProfile(_ context.Context, userId uuid.UUID) error {
	s.indexedProfiles = append(s.indexedProfiles, userId)
	return s.err
}

type updatedTaste struct {
	userId uuid.UUID
	event  dto.UserTasteEvent
}

func (s *fakeService) UpdateTaste(_ context.Context, userId uuid.UUID, event dto.UserTasteEvent) error {
	s.updatedTastes = append(s.updatedTastes, updatedTaste{userId, event})
	return s.err
}

func (s *fakeService) RelatedPosts(context.Context, uuid.UUID, string, string, string, int) ([]uuid.UUID, error) {
	return nil, nil
}

func (s *fakeService) RecommendedPosts(context.Context, [][]float32, client.Place, uuid.UUID, int) ([]client.ScoredId, error) {
	return nil, nil
}

type sent struct {
	topic string
	key   []byte
	value []byte
}

type fakeProducer struct{ sent []sent }

func (p *fakeProducer) Commit(topic string, key, value []byte, _ []sarama.RecordHeader) error {
	p.sent = append(p.sent, sent{topic, key, value})
	return nil
}

func (p *fakeProducer) Close() error { return nil }

func record(key []byte, headers ...*sarama.RecordHeader) *sarama.ConsumerMessage {
	return &sarama.ConsumerMessage{Topic: Topic, Partition: 2, Offset: 7, Key: key, Headers: headers}
}

func header(key, value string) *sarama.RecordHeader {
	return &sarama.RecordHeader{Key: []byte(key), Value: []byte(value)}
}

func TestHandleIndexesThePostOfTheKey(t *testing.T) {
	id := uuid.UUID{15: 1}
	s, p := &fakeService{}, &fakeProducer{}
	require.NoError(t, (&Consumer{service: s, producer: p}).handle(context.Background(), record(id[:])))
	assert.Equal(t, []uuid.UUID{id}, s.indexed)
	assert.Empty(t, p.sent)
}

func TestHandleIndexesThePostOfAnIndexPostTask(t *testing.T) {
	id := uuid.UUID{15: 1}
	s := &fakeService{}
	msg := record(id[:], header(common.TaskTypeHeader, "index-post"))
	require.NoError(t, (&Consumer{service: s, producer: &fakeProducer{}}).handle(context.Background(), msg))
	assert.Equal(t, []uuid.UUID{id}, s.indexed)
	assert.Empty(t, s.indexedProfiles)
}

func TestHandleIndexesTheProfileOfAnIndexProfileTask(t *testing.T) {
	userId := uuid.UUID{15: 1}
	s, p := &fakeService{}, &fakeProducer{}
	msg := record(userId[:], header(common.TaskTypeHeader, "index-profile"))
	require.NoError(t, (&Consumer{service: s, producer: p}).handle(context.Background(), msg))
	assert.Equal(t, []uuid.UUID{userId}, s.indexedProfiles)
	assert.Empty(t, s.indexed)
	assert.Empty(t, p.sent)
}

func TestHandleSendsAFailedProfileToTheRetryJobWithItsTaskType(t *testing.T) {
	userId := uuid.UUID{15: 1}
	s, p := &fakeService{err: errors.New("embedding is away")}, &fakeProducer{}
	msg := record(userId[:], header(common.TaskTypeHeader, "index-profile"))
	require.NoError(t, (&Consumer{service: s, producer: p}).handle(context.Background(), msg))

	require.Len(t, p.sent, 1)
	var e common.RetryEvent
	require.NoError(t, json.Unmarshal(p.sent[0].value, &e))
	assert.Equal(t, map[string][]byte{common.TaskTypeHeader: []byte("index-profile")}, e.Headers)
}

func TestHandleDropsAKeyThatIsNotAUuid(t *testing.T) {
	s, p := &fakeService{}, &fakeProducer{}
	require.NoError(t, (&Consumer{service: s, producer: p}).handle(context.Background(), record([]byte("nope"))))
	assert.Empty(t, s.indexed)
	assert.Empty(t, p.sent)
}

func TestHandleSkipsAnotherGroupsRetry(t *testing.T) {
	id := uuid.UUID{15: 1}
	s := &fakeService{}
	msg := record(id[:], header(common.PartitionIdHeader, "holidayfriend:holidayfriend:0:1"))
	require.NoError(t, (&Consumer{service: s, producer: &fakeProducer{}}).handle(context.Background(), msg))
	assert.Empty(t, s.indexed)
}

func TestHandleSendsAFirstFailureToTheRetryJobWithTheRecord(t *testing.T) {
	id := uuid.UUID{15: 1}
	s, p := &fakeService{err: errors.New("embedding is away")}, &fakeProducer{}
	msg := record(id[:], header(common.TaskTypeHeader, "index-post"))
	require.NoError(t, (&Consumer{service: s, producer: p}).handle(context.Background(), msg))

	require.Len(t, p.sent, 1)
	assert.Equal(t, common.RetryTopic, p.sent[0].topic)
	var e common.RetryEvent
	require.NoError(t, json.Unmarshal(p.sent[0].value, &e))
	assert.Equal(t, "holidayfriend.vector:holidayfriend.vector:2:7", e.PartitionId)
	assert.Equal(t, []byte(e.PartitionId), p.sent[0].key)
	assert.Equal(t, "embedding is away", e.Reason)
	assert.Equal(t, Topic, e.Topic)
	assert.Equal(t, id[:], e.Key)
	assert.Equal(t, map[string][]byte{common.TaskTypeHeader: []byte("index-post")}, e.Headers)
	assert.Equal(t, int64(5), int64(e.MaxFailure))
}

func TestHandleSendsALaterFailureWithItsFirstPartitionId(t *testing.T) {
	id := uuid.UUID{15: 1}
	s, p := &fakeService{err: errors.New("embedding is away")}, &fakeProducer{}
	first := "holidayfriend.vector:holidayfriend.vector:0:3"
	msg := record(id[:], header(common.PartitionIdHeader, first))
	require.NoError(t, (&Consumer{service: s, producer: p}).handle(context.Background(), msg))

	require.Len(t, p.sent, 1)
	var e common.RetryEvent
	require.NoError(t, json.Unmarshal(p.sent[0].value, &e))
	assert.Equal(t, common.RetryEvent{PartitionId: first, Reason: "embedding is away"}, e)
}

func TestHandleLeavesACancelledRecordUnmarked(t *testing.T) {
	id := uuid.UUID{15: 1}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	p := &fakeProducer{}
	err := (&Consumer{service: &fakeService{err: context.Canceled}, producer: p}).handle(ctx, record(id[:]))
	assert.ErrorIs(t, err, context.Canceled)
	assert.Empty(t, p.sent)
}

func userTasteRecord(userId uuid.UUID, value string) *sarama.ConsumerMessage {
	msg := record(userId[:], header(common.TaskTypeHeader, "user-taste"))
	msg.Value = []byte(value)
	return msg
}

func TestHandleUpdatesTheTasteOfAUserTasteTask(t *testing.T) {
	userId, eventId, postId := uuid.UUID{15: 1}, uuid.UUID{15: 3}, uuid.UUID{15: 2}
	s, p := &fakeService{}, &fakeProducer{}
	msg := userTasteRecord(userId, `{"eventId":"`+eventId.String()+`","idType":"post","id":"`+postId.String()+`","weight":0.15}`)
	require.NoError(t, (&Consumer{service: s, producer: p}).handle(context.Background(), msg))
	assert.Equal(t, []updatedTaste{{userId, dto.UserTasteEvent{EventId: eventId, Id: postId, IdType: dto.IdTypePost, Weight: 0.15}}}, s.updatedTastes)
	assert.Empty(t, s.indexed)
	assert.Empty(t, p.sent)
}

func TestHandleUpdatesTheTasteOfAProfile(t *testing.T) {
	userId, eventId, profileId := uuid.UUID{15: 1}, uuid.UUID{15: 3}, uuid.UUID{15: 4}
	s, p := &fakeService{}, &fakeProducer{}
	msg := userTasteRecord(userId, `{"eventId":"`+eventId.String()+`","idType":"profile","id":"`+profileId.String()+`","weight":1}`)
	require.NoError(t, (&Consumer{service: s, producer: p}).handle(context.Background(), msg))
	assert.Equal(t, []updatedTaste{{userId, dto.UserTasteEvent{EventId: eventId, Id: profileId, IdType: dto.IdTypeProfile, Weight: 1}}}, s.updatedTastes)
	assert.Empty(t, p.sent)
}

func TestHandleDropsAUserTasteItCannotRead(t *testing.T) {
	eventId, postId := uuid.UUID{15: 3}.String(), uuid.UUID{15: 2}.String()
	for _, value := range []string{
		``,
		`not json`,
		`{"eventId":"` + eventId + `","idType":"post","weight":1}`,
		`{"idType":"post","id":"` + postId + `","weight":1}`,
		// no type, or one it doesn't know
		`{"eventId":"` + eventId + `","id":"` + postId + `","weight":1}`,
		`{"eventId":"` + eventId + `","idType":"city","id":"` + postId + `","weight":1}`,
		`{"eventId":"` + eventId + `","idType":"post","id":"` + postId + `"}`,
		`{"eventId":"` + eventId + `","idType":"post","id":"` + postId + `","weight":-1}`,
	} {
		s, p := &fakeService{}, &fakeProducer{}
		require.NoError(t, (&Consumer{service: s, producer: p}).handle(context.Background(), userTasteRecord(uuid.UUID{15: 1}, value)))
		assert.Empty(t, s.updatedTastes, value)
		assert.Empty(t, s.indexed, value)
		assert.Empty(t, p.sent, value)
	}
}

func TestHandleSendsAFailedUserTasteToTheRetryJobWithItsValue(t *testing.T) {
	value := `{"eventId":"` + uuid.UUID{15: 3}.String() + `","idType":"post","id":"` + uuid.UUID{15: 2}.String() + `","weight":1}`
	s, p := &fakeService{err: errors.New("the post isn't indexed yet")}, &fakeProducer{}
	require.NoError(t, (&Consumer{service: s, producer: p}).handle(context.Background(), userTasteRecord(uuid.UUID{15: 1}, value)))

	require.Len(t, p.sent, 1)
	var e common.RetryEvent
	require.NoError(t, json.Unmarshal(p.sent[0].value, &e))
	assert.Equal(t, []byte(value), e.Value)
	assert.Equal(t, map[string][]byte{common.TaskTypeHeader: []byte("user-taste")}, e.Headers)
}
