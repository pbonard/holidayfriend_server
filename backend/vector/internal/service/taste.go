package service

import (
	"backend/vector/internal/dto"
	"context"
	"errors"

	"github.com/google/uuid"
)

// errNotIndexedYet is of a post that's there but not in milvus yet: a new post's user-taste comes as it's written,
// before its index-post is done. the retry job tries it again
var errNotIndexedYet = errors.New("the post isn't indexed yet")

// UpdateTaste only finds the post's vector: holidayfriend-server moves the slots, in the transaction that marks the
// event applied. a profile's vector is holidayfriend-server's own, its slot 0, it reads it itself
func (s *service) UpdateTaste(ctx context.Context, userId uuid.UUID, event dto.UserTasteEvent) error {
	if event.IdType == dto.IdTypeProfile {
		return s.profileClient.ApplyProfileTaste(ctx, userId, event.EventId, event.Id, event.Weight)
	}
	postId := event.Id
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
	return s.profileClient.ApplyTaste(ctx, userId, event.EventId, postVector, event.Weight)
}
