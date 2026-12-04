package client

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func vectorOf(size int) []float32 {
	vector := make([]float32, size)
	for i := range vector {
		vector[i] = 0.5
	}
	return vector
}

func TestOnlyVectorTakesOneOfTheCollectionsSize(t *testing.T) {
	vector, err := onlyVector([][]float32{vectorOf(Dimension)})
	require.NoError(t, err)
	assert.Len(t, vector, Dimension)
}

func TestOnlyVectorRejectsNoneManyOrAnotherSize(t *testing.T) {
	for _, embeddings := range [][][]float32{
		{},
		{vectorOf(Dimension), vectorOf(Dimension)},
		{vectorOf(768)},
	} {
		_, err := onlyVector(embeddings)
		assert.Error(t, err)
	}
}

func TestEmbedSendsTheModelAndText(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, "/api/embed", r.URL.Path)
		var req embedRequest
		require.NoError(t, json.NewDecoder(r.Body).Decode(&req))
		assert.Equal(t, embedRequest{Model: "bge-m3", Input: "title\n\nbody"}, req)
		require.NoError(t, json.NewEncoder(w).Encode(embedResponse{Embeddings: [][]float32{vectorOf(Dimension)}}))
	}))
	defer server.Close()

	vector, err := NewEmbeddingClient(server.URL, "bge-m3", time.Second).Embed(context.Background(), "title\n\nbody")
	require.NoError(t, err)
	assert.Len(t, vector, Dimension)
}

func TestEmbedFailsOnAnErrorStatus(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer server.Close()

	_, err := NewEmbeddingClient(server.URL, "bge-m3", time.Second).Embed(context.Background(), "text")
	assert.ErrorContains(t, err, "500")
}
