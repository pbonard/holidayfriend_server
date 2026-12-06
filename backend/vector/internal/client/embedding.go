package client

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"time"
)

// Dimension is the numbers of a vector, bge-m3's. the milvus collection is made with it
const Dimension = 1024

// EmbeddingClient turns text into a vector with the embedding service, text-embeddings-inference serving bge-m3 in the
// ml namespace: texts that mean alike are near each other
type EmbeddingClient interface {
	Embed(ctx context.Context, text string) ([]float32, error)
}

type embeddingClient struct {
	http *http.Client
	url  string
}

// NewEmbeddingClient has no model, the service serves the one it was started with
func NewEmbeddingClient(embeddingUrl string, timeout time.Duration) EmbeddingClient {
	return &embeddingClient{
		http: &http.Client{Timeout: timeout},
		url:  embeddingUrl + "/embed",
	}
}

type embedRequest struct {
	Inputs string `json:"inputs"`
	// unit vectors: milvus' and airflow's k-means take them as they come, so cosine is what they compare
	Normalize bool `json:"normalize"`
	// a text longer than the service's cut is cut, not refused
	Truncate bool `json:"truncate"`
}

func (c *embeddingClient) Embed(ctx context.Context, text string) ([]float32, error) {
	body, err := json.Marshal(embedRequest{Inputs: text, Normalize: true, Truncate: true})
	if err != nil {
		return nil, fmt.Errorf("embedding: fail to make embed request: %w", err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.url, bytes.NewReader(body))
	if err != nil {
		return nil, fmt.Errorf("embedding: fail to make embed request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	res, err := c.http.Do(req)
	if err != nil {
		return nil, fmt.Errorf("embedding: fail to call embed: %w", err)
	}
	defer res.Body.Close()
	if res.StatusCode < 200 || res.StatusCode >= 300 {
		return nil, fmt.Errorf("embedding: embed returned status %s", res.Status)
	}
	// one vector per input
	var embeddings [][]float32
	if err := json.NewDecoder(res.Body).Decode(&embeddings); err != nil {
		return nil, fmt.Errorf("embedding: fail to read embedding: %w", err)
	}
	return onlyVector(embeddings)
}

// onlyVector is the vector of the one text asked for. another model's size is an error, milvus wouldn't take it
func onlyVector(embeddings [][]float32) ([]float32, error) {
	if len(embeddings) != 1 || len(embeddings[0]) != Dimension {
		sizes := make([]int, len(embeddings))
		for i, vector := range embeddings {
			sizes[i] = len(vector)
		}
		return nil, fmt.Errorf("embedding: returned %d embeddings of %v numbers, want one of %d", len(embeddings), sizes, Dimension)
	}
	return embeddings[0], nil
}
