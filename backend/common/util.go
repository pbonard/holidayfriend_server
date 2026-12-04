package common

import (
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"os"
)

// RequiredEnv is the env's value, or the process exits: a service missing its config shouldn't start
func RequiredEnv(name string) string {
	value, ok := os.LookupEnv(name)
	if !ok {
		slog.Error(name + " is not set")
		os.Exit(1)
	}
	return value
}

// CreateTLSConfig trusts the ca cert when one is given, and shows the client cert when one is given
func CreateTLSConfig(certFile, keyFile, caCertFile string) (*tls.Config, error) {
	tlsConfig := &tls.Config{}
	if certFile != "" {
		clientCert, err := tls.LoadX509KeyPair(certFile, keyFile)
		if err != nil {
			return nil, fmt.Errorf("fail to load client cert/key: %w", err)
		}
		tlsConfig.Certificates = []tls.Certificate{clientCert}
	}
	if caCertFile != "" {
		caCert, err := os.ReadFile(caCertFile)
		if err != nil {
			return nil, fmt.Errorf("fail to read ca cert: %w", err)
		}
		caCertPool := x509.NewCertPool()
		if !caCertPool.AppendCertsFromPEM(caCert) {
			return nil, fmt.Errorf("fail to append ca cert to pool")
		}
		tlsConfig.RootCAs = caCertPool
	}
	return tlsConfig, nil
}

// AddJitter is base ± 10%, so records that failed together aren't retried together
func AddJitter(base int64) int64 {
	if base <= 0 {
		return base
	}
	multiplier := rand.Float64()*2.0 - 1.0
	return base + int64(float64(base)*0.10*multiplier)
}

func Marshal(v any) []byte {
	b, err := json.Marshal(v)
	if err != nil {
		slog.Error("fail to marshal", "err", err)
		return nil
	}
	return b
}
