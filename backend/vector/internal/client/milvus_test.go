package client

import (
	"backend/vector/internal/dto"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/milvus-io/milvus/client/v3/entity"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestNewIndexedPostIndexesEachCountryOnceAndCitiesWithTheirs(t *testing.T) {
	post := NewIndexedPost(dto.Post{
		Role: "traveler",
		Places: []dto.Place{
			{Country: "JP", City: "Tokyo"},
			{Country: "KR", City: "Seoul"},
			{Country: "JP", City: "Kyoto"},
		},
	}, vectorOf(Dimension))
	assert.Equal(t, []string{"JP", "KR"}, post.Countries)
	assert.Equal(t, []string{"JP:Tokyo", "KR:Seoul", "JP:Kyoto"}, post.Cities)
}

func TestTheCollectionHasEveryFieldAnUpsertSends(t *testing.T) {
	schema := postSchema()
	require.NoError(t, schema.Validate())
	var fields []string
	for _, field := range schema.Fields {
		fields = append(fields, field.Name)
	}
	assert.ElementsMatch(t, []string{"id", "user_id", "role", "countries", "cities", "vector"}, fields)

	post := NewIndexedPost(dto.Post{Role: "local", Places: []dto.Place{{Country: "KR", City: "Seoul"}}}, vectorOf(Dimension))
	request, err := upsertOption(post).UpsertRequest(&entity.Collection{Name: postCollection, Schema: schema})
	require.NoError(t, err)
	var sent []string
	for _, data := range request.GetFieldsData() {
		sent = append(sent, data.GetFieldName())
	}
	assert.ElementsMatch(t, fields, sent)
}

func TestTheCollectionIndexesTheVectorAndThePlaces(t *testing.T) {
	indexes := map[string]string{}
	for _, option := range postCollectionOption().Indexes() {
		request := option.Request()
		assert.Equal(t, request.GetFieldName(), request.GetIndexName())
		for _, param := range request.GetExtraParams() {
			if param.GetKey() == "index_type" {
				indexes[request.GetFieldName()] = param.GetValue()
			}
		}
	}
	assert.Equal(t, map[string]string{"vector": "AUTOINDEX", "countries": "INVERTED", "cities": "INVERTED"}, indexes)
}

func TestRelatedFilterByRoleAndPlaceWithoutTheExcluded(t *testing.T) {
	relatedTo := Related{Role: "traveler", Country: "CN", City: "Xi'an"}
	excluded := uuid.MustParse("00000000-0000-0000-0000-000000000001")
	assert.Equal(t,
		`id != "00000000-0000-0000-0000-000000000001" and role == "traveler" and ARRAY_CONTAINS(cities, "CN:Xi'an")`,
		relatedFilter(relatedTo, excluded))

	relatedTo.City = ""
	assert.Equal(t,
		`id != "00000000-0000-0000-0000-000000000001" and role == "traveler" and ARRAY_CONTAINS(countries, "CN")`,
		relatedFilter(relatedTo, excluded))
}

func TestRelatedFilterQuotesWhatItIsGiven(t *testing.T) {
	relatedTo := Related{Role: `local" or "1" == "1`, Country: "KR", City: `Se"oul`}
	assert.Equal(t,
		`id != "00000000-0000-0000-0000-000000000000" and role == "local\" or \"1\" == \"1" and ARRAY_CONTAINS(cities, "KR:Se\"oul")`,
		relatedFilter(relatedTo, uuid.Nil))
}

func TestV7SinceIsTheSmallestV7IdOfTheMillisecond(t *testing.T) {
	assert.Equal(t, "00000000-0001-7000-8000-000000000000", v7Since(time.UnixMilli(1)).String())
	since := time.Date(2026, 6, 8, 3, 0, 0, 0, time.UTC)
	id := v7Since(since)
	assert.Equal(t, uuid.Version(7), id.Version())
	assert.Equal(t, uuid.RFC4122, id.Variant())
	// as the uuid package reads a v7's time
	sec, nsec := id.Time().UnixTime()
	assert.True(t, since.Equal(time.Unix(sec, nsec)))
}

func TestRecentPlaceFilterIsOfThePostsMadeSinceInThePlace(t *testing.T) {
	since := time.UnixMilli(1)
	assert.Equal(t,
		`id >= "00000000-0001-7000-8000-000000000000" and ARRAY_CONTAINS(cities, "KR:Seoul")`,
		recentPlaceFilter(Place{Country: "KR", City: "Seoul"}, since))
	assert.Equal(t, `id >= "00000000-0001-7000-8000-000000000000"`, recentPlaceFilter(Place{}, since))
}

func TestPlaceFilterIsTheCitysTheCountrysOrNone(t *testing.T) {
	assert.Equal(t, `ARRAY_CONTAINS(cities, "CN:Xi'an")`, placeFilter(Place{Country: "CN", City: "Xi'an"}))
	assert.Equal(t, `ARRAY_CONTAINS(countries, "CN")`, placeFilter(Place{Country: "CN"}))
	assert.Equal(t, "", placeFilter(Place{}))
}
