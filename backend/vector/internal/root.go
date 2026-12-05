package internal

import (
	"backend/common"
	"backend/common/producer"
	"backend/common/proto"
	"backend/vector/internal/client"
	"backend/vector/internal/consumer"
	"backend/vector/internal/grpccontroller"
	"backend/vector/internal/service"
	"context"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"google.golang.org/grpc"
)

// grpcAddress is where holidayfriend-server asks for related posts, through the service's port 80
const grpcAddress = ":50051"

// NewServer indexes the posts and profiles of the holidayfriend.vector topic and answers which posts are alike, and
// which are like a person's tastes, until SIGTERM. it exits
// when it can't start or the consumer stops by itself: the pod restarts instead
func NewServer() {
	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{AddSource: true})))

	// SIGTERM from kubernetes or ctrl-c: the grpc server finishes its calls, the consumer leaves its group
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	// holidayfriend-server has the posts and profiles, a changed one is read through its grpc, and keeps the profiles'
	// taste vectors: host:port
	grpcClient, err := client.NewGRPCClient(common.RequiredEnv("SERVER_GRPC_ADDRESS"))
	exitOnError(err, "fail to connect to holidayfriend-server")
	defer grpcClient.Close()

	timeoutSeconds, err := strconv.Atoi(common.RequiredEnv("OLLAMA_TIMEOUT_SECONDS"))
	exitOnError(err, "OLLAMA_TIMEOUT_SECONDS must be a number of seconds")
	e := client.NewEmbeddingClient(
		common.RequiredEnv("OLLAMA_URL"),
		common.RequiredEnv("OLLAMA_EMBEDDING_MODEL"),
		time.Duration(timeoutSeconds)*time.Second,
	)

	// a server without milvus doesn't start, the pod restarts until it's there
	m, err := client.NewMilvusClient(ctx, common.RequiredEnv("MILVUS_URL"))
	exitOnError(err, "fail to connect to milvus")
	defer m.Close(context.Background())

	// the places' k-means centroids airflow writes, and the posts each one found, kept a while
	v, err := client.NewValkeyClient()
	exitOnError(err, "fail to connect to valkey")
	defer v.Close()

	s := service.NewService(grpcClient, e, m, v)

	p, err := producer.NewSyncProducer("vector")
	exitOnError(err, "fail to create the producer")
	defer p.Close()

	c, err := consumer.NewConsumer(s, p)
	exitOnError(err, "fail to create the consumer")

	lis, err := net.Listen("tcp", grpcAddress)
	exitOnError(err, "fail to listen on "+grpcAddress)
	g := grpc.NewServer()
	proto.RegisterVectorServiceServer(g, grpccontroller.NewGRPCController(s))
	go func() {
		slog.Info("grpc listening", "address", grpcAddress)
		if err := g.Serve(lis); err != nil {
			slog.Error("fail to serve grpc", "err", err)
			os.Exit(1)
		}
	}()

	err = c.Run(ctx)
	g.GracefulStop()
	if err != nil || ctx.Err() == nil {
		slog.Error("consumer stopped", "err", err)
		os.Exit(1)
	}
	slog.Info("shut down")
}

func exitOnError(err error, msg string) {
	if err != nil {
		slog.Error(msg, "err", err)
		os.Exit(1)
	}
}
