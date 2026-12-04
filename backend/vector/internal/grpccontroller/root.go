package grpccontroller

import (
	"backend/common/proto"
	"backend/vector/internal/service"
	"context"
	"log/slog"

	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// maxLimit bounds a request's limit: milvus searches for as many
const maxLimit = 100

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
