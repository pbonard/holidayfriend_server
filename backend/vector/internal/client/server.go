package client

import (
	"fmt"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// NewServerConn is the one connection to holidayfriend-server's grpc at address, host:port, that PostClient and
// ProfileClient share: one service behind one name, so one connection does. it connects on the first call, and
// again after the connection fails. the caller closes it
func NewServerConn(address string) (*grpc.ClientConn, error) {
	conn, err := grpc.NewClient(address, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil, fmt.Errorf("fail to make the holidayfriend-server connection: %w", err)
	}
	return conn, nil
}
