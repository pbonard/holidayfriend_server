package service

import (
	"context"
	"errors"

	"github.com/google/uuid"
)

// errNotIndexedYet is of a post that's there but not in milvus yet: a new post's user-taste comes as it's written,
// before its index-post is done. the retry job tries it again
var errNotIndexedYet = errors.New("the post isn't indexed yet")

// UpdateTaste only finds the post's vector: holidayfriend-server moves the slots, in the transaction that marks the
// event applied
func (s *service) UpdateTaste(ctx context.Context, userId, eventId, postId uuid.UUID, eventWeight float32) error {
	postVector, err := s.milvusClient.FindVector(ctx, postId)
	if err != nil {
		return err
	}
	if postVector == nil {
		post, err := s.postClient.GetPost(ctx, postId)
		if err != nil {
			return err
		}
		// gone, nothing to like
		if post == nil {
			return nil
		}
		return errNotIndexedYet
	}
	return s.profileClient.ApplyTaste(ctx, userId, eventId, postVector, eventWeight)
}
