package service

import (
	"backend/vector/internal/client"
	"math"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

func TestNearestVectorsAreAsNearAsTheirNearestTaste(t *testing.T) {
	vectors := [][]float32{{1, 0, 0}, {0, 1, 0}, {0, 0, 1}, {-1, 0, 0}}
	tastes := [][]float32{{1, 0, 0}, {0, 0.6, 0.8}}
	assert.Equal(t, []int{0, 2, 1}, nearestKmeanIndexes(tastes, vectors, 3))
	assert.Equal(t, []int{0}, nearestKmeanIndexes(tastes, vectors, 1))
	assert.Equal(t, []int{0, 2, 1, 3}, nearestKmeanIndexes(tastes, vectors, 10))
}

// the posts of these are of cosine 0: their blended score is their freshness, by its weight
func TestFreshnessFallsToOneOverEInItsRolesTau(t *testing.T) {
	now := time.Date(2026, 12, 5, 0, 0, 0, 0, time.UTC)
	day := 24 * time.Hour
	assert.InDelta(t, freshnessWeight, blendedScore(client.ScoredId{Id: v7At(now, 1), Role: "traveler"}, now), 1e-6)
	assert.InDelta(t, freshnessWeight*math.Exp(-1), blendedScore(client.ScoredId{Id: v7At(now.Add(-travelerTauDays*day), 1), Role: "traveler"}, now), 1e-6)
	assert.InDelta(t, freshnessWeight*math.Exp(-1), blendedScore(client.ScoredId{Id: v7At(now.Add(-localTauDays*day), 1), Role: "local"}, now), 1e-6)
	// a role that's neither fades as a traveler's
	assert.InDelta(t, freshnessWeight*math.Exp(-1), blendedScore(client.ScoredId{Id: v7At(now.Add(-travelerTauDays*day), 1)}, now), 1e-6)
}

func TestFreshnessOfAPostFromAheadOfTheClockIsWhole(t *testing.T) {
	now := time.Date(2026, 12, 5, 0, 0, 0, 0, time.UTC)
	assert.InDelta(t, freshnessWeight, blendedScore(client.ScoredId{Id: v7At(now.Add(time.Minute), 1)}, now), 1e-6)
}

func TestBlendedScoreIsCosineAndFreshnessByTheirWeights(t *testing.T) {
	now := time.Date(2026, 12, 5, 0, 0, 0, 0, time.UTC)
	post := client.ScoredId{Id: v7At(now, 1), Score: 0.5, Role: "local"}
	assert.InDelta(t, cosineWeight*0.5+freshnessWeight*1, blendedScore(post, now), 1e-6)
}
