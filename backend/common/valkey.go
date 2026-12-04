package common

import (
	"fmt"
	"os"

	"github.com/valkey-io/valkey-go"
)

// NewValkeyClient connects to valkey over tls with the VALKEY_* env of the config map, as my-server's services do
func NewValkeyClient() (valkey.Client, error) {
	tlsConfig, err := CreateTLSConfig("", "", os.Getenv("VALKEY_CA_CERT_PATH"))
	if err != nil {
		return nil, fmt.Errorf("fail to create tls config for valkey: %w", err)
	}
	tlsConfig.ServerName = os.Getenv("VALKEY_HOST")
	client, err := valkey.NewClient(valkey.ClientOption{
		InitAddress: []string{os.Getenv("VALKEY_ADDRESS")},
		TLSConfig:   tlsConfig,
		Username:    os.Getenv("VALKEY_USERNAME"),
		Password:    os.Getenv("VALKEY_PASSWORD"),
	})
	if err != nil {
		return nil, fmt.Errorf("fail to connect to valkey: %w", err)
	}
	return client, nil
}
