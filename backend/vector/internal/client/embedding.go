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

// EmbeddingClient turns text into a vector with ollama's embedding model: texts that mean alike are near each other
type EmbeddingClient interface {
	Embed(ctx context.Context, text string) ([]float32, error)
}

type embeddingClient struct {
	http  *http.Client
	url   string
	model string
}

func NewEmbeddingClient(ollamaUrl, model string, timeout time.Duration) EmbeddingClient {
	return &embeddingClient{
		http:  &http.Client{Timeout: timeout},
		url:   ollamaUrl + "/api/embed",
		model: model,
	}
}

type embedRequest struct {
	Model string `json:"model"`
	Input string `json:"input"`
}

type embedResponse struct {
	Embeddings [][]float32 `json:"embeddings"`
}

func (c *embeddingClient) Embed(ctx context.Context, text string) ([]float32, error) {
	body, err := json.Marshal(embedRequest{Model: c.model, Input: text})
	if err != nil {
		return nil, fmt.Errorf("ollama: fail to make embed request: %w", err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.url, bytes.NewReader(body))
	if err != nil {
		return nil, fmt.Errorf("ollama: fail to make embed request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	res, err := c.http.Do(req)
	if err != nil {
		return nil, fmt.Errorf("ollama: fail to call embed: %w", err)
	}
	defer res.Body.Close()
	if res.StatusCode < 200 || res.StatusCode >= 300 {
		return nil, fmt.Errorf("ollama: embed returned status %s", res.Status)
	}
	var embedded embedResponse
	if err := json.NewDecoder(res.Body).Decode(&embedded); err != nil {
		return nil, fmt.Errorf("ollama: fail to read embedding: %w", err)
	}
	return onlyVector(embedded.Embeddings)
}

// onlyVector is the vector of the one text asked for. another model's size is an error, milvus wouldn't take it
func onlyVector(embeddings [][]float32) ([]float32, error) {
	if len(embeddings) != 1 || len(embeddings[0]) != Dimension {
		sizes := make([]int, len(embeddings))
		for i, vector := range embeddings {
			sizes[i] = len(vector)
		}
		return nil, fmt.Errorf("ollama: returned %d embeddings of %v numbers, want one of %d", len(embeddings), sizes, Dimension)
	}
	return embeddings[0], nil
}
