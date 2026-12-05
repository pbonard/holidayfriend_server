package client

import (
	"encoding/binary"
	"math"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestACityFallsBackToItsCountryThenGlobal(t *testing.T) {
	assert.Equal(t, []Place{{Country: "KR", City: "Seoul"}, {Country: "KR"}, {}}, fallbackPlaces(Place{Country: "KR", City: "Seoul"}))
	assert.Equal(t, []Place{{Country: "KR"}, {}}, fallbackPlaces(Place{Country: "KR"}))
	assert.Equal(t, []Place{{}}, fallbackPlaces(Place{}))
}

func TestKeysAreKmeansPysAndTheRecommendedUnderTheirPlaceAndIndex(t *testing.T) {
	assert.Equal(t, "holidayfriend:kmeans:KR:Seoul", kmeansKey(Place{Country: "KR", City: "Seoul"}))
	assert.Equal(t, "holidayfriend:kmeans:KR", kmeansKey(Place{Country: "KR"}))
	assert.Equal(t, "holidayfriend:kmeans:global", kmeansKey(Place{}))
	assert.Equal(t, "holidayfriend:recommended:KR:Seoul:7", recommendedKey(Place{Country: "KR", City: "Seoul"}, 7))
	assert.Equal(t, "holidayfriend:recommended:global:0", recommendedKey(Place{}, 0))
}

func TestCentroidsAreTheirLittleEndianFloat32sOneAfterTheOther(t *testing.T) {
	raw := make([]byte, 2*Dimension*4)
	binary.LittleEndian.PutUint32(raw, math.Float32bits(1))
	binary.LittleEndian.PutUint32(raw[(2*Dimension-1)*4:], math.Float32bits(-0.5))
	centroids := decodeCentroids(raw)
	require.Len(t, centroids, 2)
	assert.Len(t, centroids[1], Dimension)
	assert.Equal(t, float32(1), centroids[0][0])
	assert.Equal(t, float32(-0.5), centroids[1][Dimension-1])
}

func TestCentroidsOfAnotherSizeAreNone(t *testing.T) {
	assert.Nil(t, decodeCentroids(nil))
	assert.Nil(t, decodeCentroids(make([]byte, Dimension*4+1)))
}

func TestScoredIdsReadBackFromTheirBytes(t *testing.T) {
	posts := []ScoredId{{Id: uuid.UUID{15: 1}, Score: 0.75, Role: "local"}, {Id: uuid.UUID{0: 9}, Score: -0.25, Role: "traveler"}}
	raw := encodeScoredIds(posts)
	assert.Len(t, raw, 2*scoredIdSize)
	decoded, ok := decodeScoredIds(raw)
	require.True(t, ok)
	assert.Equal(t, posts, decoded)
}

func TestNoScoredIdsAreKeptAsNone(t *testing.T) {
	decoded, ok := decodeScoredIds(encodeScoredIds(nil))
	assert.True(t, ok)
	assert.Empty(t, decoded)
	_, ok = decodeScoredIds(make([]byte, scoredIdSize+1))
	assert.False(t, ok)
}

func TestAScoredIdOfAnUnknownRoleByteIsNotRead(t *testing.T) {
	raw := encodeScoredIds([]ScoredId{{Id: uuid.UUID{15: 1}, Role: "local"}})
	raw[scoredIdSize-1] = 7
	_, ok := decodeScoredIds(raw)
	assert.False(t, ok)
}
