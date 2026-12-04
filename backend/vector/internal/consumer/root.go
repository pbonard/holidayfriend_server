package consumer

import (
	"backend/common"
	"backend/common/producer"
	"backend/vector/internal/dto"
	"backend/vector/internal/service"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"os"
	"strings"
	"sync"

	"github.com/IBM/sarama"
	"github.com/google/uuid"
)

// Topic is what to index, by the record's taskType header. indexPostTask keyed by post id: my-server's cdc-job sends
// one for every change of a post row, k8s/holidayfriend-backfill-job.yaml one for every post. indexProfileTask keyed by
// user id: the cdc-job sends one for every profile holidayfriend-server saves, from its outbox row. userTasteTask keyed
// by user id: holidayfriend-server sends one for a post its user did something with. its own topic, so a burst of them
// doesn't hold up the reports on the holidayfriend topic
const Topic = "holidayfriend.vector"

// indexProfileTask is holidayfriend-server's kafka::INDEX_PROFILE_TASK. a record of any other taskType, "index-post"
// or none, is a post's
const indexProfileTask = "index-profile"

// userTasteTask is holidayfriend-server's kafka::taste::USER_TASTE_TASK, its value a userTaste
const userTasteTask = "user-taste"

// groupId is the consumer group, and the prefix of the retry job's partitionId of this group's failed records
const groupId = "holidayfriend.vector"

type Consumer struct {
	consumerGroup sarama.ConsumerGroup
	service       service.Service
	producer      producer.SyncProducer
}

func NewConsumer(s service.Service, p producer.SyncProducer) (*Consumer, error) {
	consumerGroup, err := connectConsumer()
	if err != nil {
		return nil, fmt.Errorf("fail to create consumer group client: %w", err)
	}
	return &Consumer{consumerGroup: consumerGroup, service: s, producer: p}, nil
}

func connectConsumer() (sarama.ConsumerGroup, error) {
	cfg := sarama.NewConfig()
	cfg.ClientID = "vector"
	tlsConfig, err := common.CreateTLSConfig(os.Getenv("KAFKA_USER_CERT_PATH"), os.Getenv("KAFKA_USER_KEY_PATH"), os.Getenv("KAFKA_CA_CERT_PATH"))
	if err != nil {
		return nil, err
	}
	cfg.Net.TLS.Config = tlsConfig
	cfg.Net.TLS.Enable = true

	cfg.Consumer.Return.Errors = true
	cfg.Consumer.Group.Rebalance.GroupStrategies = []sarama.BalanceStrategy{sarama.NewBalanceStrategySticky()}
	// a new group starts from what's kept, so the posts changed before it ran are indexed too
	cfg.Consumer.Offsets.Initial = sarama.OffsetOldest

	return sarama.NewConsumerGroup([]string{os.Getenv("KAFKA_ADDRESS")}, groupId, cfg)
}

func (c *Consumer) Setup(_ sarama.ConsumerGroupSession) error {
	return nil
}

func (c *Consumer) Cleanup(_ sarama.ConsumerGroupSession) error {
	return nil
}

// ConsumeClaim is one partition's records in order, each partition in its own goroutine
func (c *Consumer) ConsumeClaim(session sarama.ConsumerGroupSession, claim sarama.ConsumerGroupClaim) error {
	for {
		select {
		case msg, ok := <-claim.Messages():
			if !ok {
				return nil
			}
			// a failed retry publish leaves the offset unmarked, the session restarts from the last commit
			if err := c.handle(session.Context(), msg); err != nil {
				return err
			}
			session.MarkMessage(msg, "")
		case <-session.Context().Done():
			return nil
		}
	}
}

// Run consumes the topic until ctx is done, then leaves the group. an error when the group stopped by itself
func (c *Consumer) Run(ctx context.Context) error {
	go func() {
		for err := range c.consumerGroup.Errors() {
			slog.Error("consumer group error", "err", err)
		}
	}()

	var consumeErr error
	wg := &sync.WaitGroup{}
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			// returns at every rebalance, and is called again to join the new one
			if err := c.consumerGroup.Consume(ctx, []string{Topic}, c); err != nil {
				if !errors.Is(err, sarama.ErrClosedConsumerGroup) {
					consumeErr = err
				}
				return
			}
			if ctx.Err() != nil {
				return
			}
		}
	}()
	slog.Info("consumer up and running", "topic", Topic, "group", groupId)

	wg.Wait()
	if err := c.consumerGroup.Close(); err != nil {
		slog.Error("fail to close the consumer group", "err", err)
	}
	return consumeErr
}

// handle is one record: the post or profile is indexed, or handed to the retry job when it couldn't be. an error only when
// neither worked
func (c *Consumer) handle(ctx context.Context, message *sarama.ConsumerMessage) error {
	retryPartitionId, taskType := "", ""
	for _, h := range message.Headers {
		switch string(h.Key) {
		case common.PartitionIdHeader:
			retryPartitionId = string(h.Value)
		case common.TaskTypeHeader:
			taskType = string(h.Value)
		}
	}
	// the retry job's record for another group, should one ever share the topic
	if retryPartitionId != "" && !strings.HasPrefix(retryPartitionId, groupId+":") {
		return nil
	}
	// only the key: the post or profile is read as it is now, and a deleted post's value is null. a key that isn't a
	// uuid is dropped, retrying won't fix it
	id, err := uuid.FromBytes(message.Key)
	if err != nil {
		slog.Error("fail to parse record key", "err", err, "key", message.Key, "taskType", taskType)
		return nil
	}
	switch taskType {
	case indexProfileTask:
		err = c.service.IndexProfile(ctx, id)
	case userTasteTask:
		taste, ok := parseUserTaste(message.Value)
		if !ok {
			slog.Error("fail to parse user taste", "value", string(message.Value), "userId", id)
			return nil
		}
		err = c.service.UpdateTaste(ctx, id, taste)
	default:
		err = c.service.IndexPost(ctx, id)
	}
	if err == nil {
		return nil
	}
	// a rebalance or shutdown cancelled it, the partition's next owner reads the record again
	if ctx.Err() != nil {
		return ctx.Err()
	}
	slog.Warn("record goes to the retry job",
		"topic", message.Topic,
		"partition", message.Partition,
		"offset", message.Offset,
		"taskType", taskType,
		"id", id,
		"reason", err.Error())
	e := retryEvent(message, retryPartitionId, err.Error())
	// keyed by partition id so the events of one retry stay ordered in the job
	return c.producer.Commit(common.RetryTopic, []byte(e.PartitionId), common.Marshal(e), nil)
}

// parseUserTaste is false of a value that isn't one, or of a weight that would add nothing or break the sums: retrying
// won't fix it
func parseUserTaste(value []byte) (dto.UserTasteEvent, bool) {
	var taste dto.UserTasteEvent
	if err := json.Unmarshal(value, &taste); err != nil {
		return dto.UserTasteEvent{}, false
	}
	weight := float64(taste.Weight)
	knownType := taste.IdType == dto.IdTypePost || taste.IdType == dto.IdTypeProfile
	if taste.EventId == uuid.Nil || taste.Id == uuid.Nil || !knownType || !(weight > 0) || math.IsInf(weight, 0) {
		return dto.UserTasteEvent{}, false
	}
	return taste, true
}

// retryEvent of a record's first failure carries how to retry it and the record itself, a later one only its
// partitionId and reason
func retryEvent(message *sarama.ConsumerMessage, retryPartitionId, reason string) common.RetryEvent {
	// a retried record keeps the id of its first failure, the job counts its tries by it
	if retryPartitionId != "" {
		return common.RetryEvent{PartitionId: retryPartitionId, Reason: reason}
	}
	e := common.RetryEvent{
		PartitionId: fmt.Sprintf("%s:%s:%d:%d", groupId, message.Topic, message.Partition, message.Offset),
		Reason:      reason,
		Backoff:     common.AddJitter(2000),
		Multiplier:  2,
		Cap:         15000000,
		MaxFailure:  5,
		Topic:       message.Topic,
		Key:         message.Key,
		Headers:     make(map[string][]byte, len(message.Headers)),
		Value:       message.Value,
	}
	for _, h := range message.Headers {
		if string(h.Key) != common.PartitionIdHeader {
			e.Headers[string(h.Key)] = h.Value
		}
	}
	return e
}
