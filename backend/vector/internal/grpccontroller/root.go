package grpccontroller

import (
	"backend/common/proto"
	"backend/vector/internal/client"
	"backend/vector/internal/service"
	"context"
	"log/slog"

	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// maxLimit bounds a request's limit: milvus searches for as many
const maxLimit = 100

// maxTastes bounds a recommendation's tastes, each compared with every centroid: a person has 21 at most, their
// profile's and 20 behavioral
const maxTastes = 21

type GRPCController struct {
	service service.Service
	proto.UnimplementedVectorServiceServer
}

func NewGRPCController(s service.Service) *GRPCController {
	return &GRPCController{service: s}
}

// RelatedPosts is what holidayfriend-server asks for the row under a post's page
func (gc *GRPCController) RelatedPosts(ctx context.Context, in *proto.RelatedPostsRequest) (*proto.RelatedPostsResponse, error) {
	id, err := uuid.FromBytes(in.Id)
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, "id is not a uuid")
	}
	if in.Role == "" || in.Country == "" || in.City == "" {
		return nil, status.Error(codes.InvalidArgument, "role, country and city are required")
	}
	if in.Limit == 0 || in.Limit > maxLimit {
		return nil, status.Errorf(codes.InvalidArgument, "limit must be 1 to %d", maxLimit)
	}
	ids, err := gc.service.RelatedPosts(ctx, id, in.Role, in.Country, in.City, int(in.Limit))
	if err != nil {
		slog.Error("fail to search related posts", "err", err, "postId", id)
		return nil, status.Error(codes.Internal, "fail to search related posts")
	}
	res := &proto.RelatedPostsResponse{Ids: make([][]byte, len(ids))}
	for i, relatedId := range ids {
		res.Ids[i] = relatedId[:]
	}
	return res, nil
}

// RecommendedPosts is what holidayfriend-server asks for the posts of a place most like a person's favorite tastes
func (gc *GRPCController) RecommendedPosts(ctx context.Context, in *proto.RecommendedPostsRequest) (*proto.RecommendedPostsResponse, error) {
	if len(in.Tastes) == 0 || len(in.Tastes) > maxTastes {
		return nil, status.Errorf(codes.InvalidArgument, "tastes must be 1 to %d", maxTastes)
	}
	tastes := make([][]float32, len(in.Tastes))
	for i, taste := range in.Tastes {
		if len(taste.Vector) != client.Dimension {
			return nil, status.Errorf(codes.InvalidArgument, "a taste must be of %d numbers", client.Dimension)
		}
		tastes[i] = taste.Vector
	}
	if in.Country == "" && in.City != "" {
		return nil, status.Error(codes.InvalidArgument, "a city needs its country")
	}
	if in.Limit == 0 || in.Limit > maxLimit {
		return nil, status.Errorf(codes.InvalidArgument, "limit must be 1 to %d", maxLimit)
	}
	// none for the first page
	var cursor uuid.UUID
	if len(in.Cursor) > 0 {
		parsed, err := uuid.FromBytes(in.Cursor)
		if err != nil {
			return nil, status.Error(codes.InvalidArgument, "cursor is not a uuid")
		}
		cursor = parsed
	}
	place := client.Place{Country: in.Country, City: in.City}
	posts, err := gc.service.RecommendedPosts(ctx, tastes, place, cursor, int(in.Limit))
	if err != nil {
		slog.Error("fail to search recommended posts", "err", err, "country", in.Country, "city", in.City)
		return nil, status.Error(codes.Internal, "fail to search recommended posts")
	}
	// the scores only order the posts, holidayfriend-server needs the order alone
	res := &proto.RecommendedPostsResponse{Ids: make([][]byte, len(posts))}
	for i, post := range posts {
		res.Ids[i] = post.Id[:]
	}
	return res, nil
}
