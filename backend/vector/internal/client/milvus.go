package client

import (
	"backend/vector/internal/dto"
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"slices"
	"time"

	"github.com/google/uuid"
	"github.com/milvus-io/milvus/client/v3/column"
	"github.com/milvus-io/milvus/client/v3/entity"
	"github.com/milvus-io/milvus/client/v3/index"
	"github.com/milvus-io/milvus/client/v3/milvusclient"
)

// the posts' vectors in milvus. vitess has the posts, this only says which ones are alike
const postCollection = "post"

// callTimeout bounds connecting and each call with its retries: the sdk's own would go on while milvus is away
const callTimeout = 10 * time.Second

// Related is what a search is for: the posts like the vector, by the same kind of people
type Related struct {
	Vector  []float32
	Role    string
	Country string
	// "" for anywhere in the country
	City string
}

// Place is where a search's posts are: "" city for anywhere in the country, "" country too for anywhere at all
type Place struct {
	Country string
	City    string
}

// ScoredId is a post a search found, with its cosine similarity to what was searched for
type ScoredId struct {
	Id    uuid.UUID
	Score float32
	// 'local' or 'traveler', the post's. SearchPlace's only, "" of SearchRelated's
	Role string
}

// IndexedPost is a post as it's indexed: its vector, and what a search filters by
type IndexedPost struct {
	Id        uuid.UUID
	UserId    uuid.UUID
	Role      string
	Countries []string
	Cities    []string
	Vector    []float32
}

func NewIndexedPost(post dto.Post, vector []float32) IndexedPost {
	countries := make([]string, 0, len(post.Places))
	cities := make([]string, 0, len(post.Places))
	for _, place := range post.Places {
		countries = append(countries, place.Country)
		cities = append(cities, indexedCity(place.Country, place.City))
	}
	slices.Sort(countries)
	return IndexedPost{
		Id:        post.Id,
		UserId:    post.UserId,
		Role:      post.Role,
		Countries: slices.Compact(countries),
		Cities:    cities,
		Vector:    vector,
	}
}

// indexedCity is a city as it's indexed, with the country: the same city name can be in two countries
func indexedCity(country, city string) string {
	return country + ":" + city
}

type MilvusClient interface {
	// UpsertPost adds the post, or replaces the one of its id
	UpsertPost(ctx context.Context, post IndexedPost) error
	// DeletePost of one that isn't there is fine
	DeletePost(ctx context.Context, id uuid.UUID) error
	// FindVector is the vector of the post, nil when it isn't indexed yet
	FindVector(ctx context.Context, id uuid.UUID) ([]float32, error)
	// SearchRelated is the ids of the posts most like the vector, the nearest first, without the post of excludedId:
	// the one seen, the nearest of all
	SearchRelated(ctx context.Context, relatedTo Related, excludedId uuid.UUID, limit int) ([]uuid.UUID, error)
	// SearchPlace is the posts of the place made since most like the vector, the nearest first, by locals and
	// travelers both, each with its role
	SearchPlace(ctx context.Context, vector []float32, place Place, since time.Time, limit int) ([]ScoredId, error)
	Close(ctx context.Context) error
}

type milvusClient struct {
	client *milvusclient.Client
}

// NewMilvusClient connects, makes the collection when there's none and loads it. url is http://host:port
func NewMilvusClient(ctx context.Context, url string) (MilvusClient, error) {
	ctx, cancel := context.WithTimeout(ctx, callTimeout)
	defer cancel()
	client, err := milvusclient.New(ctx, &milvusclient.ClientConfig{
		Address: url,
		// a heartbeat every 10 seconds, with the calls' metrics
		TelemetryConfig: &milvusclient.TelemetryConfig{Enabled: false},
	})
	if err != nil {
		return nil, fmt.Errorf("milvus: fail to connect: %w", err)
	}
	has, err := client.HasCollection(ctx, milvusclient.NewHasCollectionOption(postCollection))
	if err != nil {
		return nil, fmt.Errorf("milvus: fail to find the collection: %w", err)
	}
	if !has {
		if err := client.CreateCollection(ctx, postCollectionOption()); err != nil {
			return nil, fmt.Errorf("milvus: fail to create the collection: %w", err)
		}
	} else if err := createPlaceIndexes(ctx, client); err != nil {
		return nil, err
	}
	// a collection made without loading, or released, can't be searched. loading a loaded one is a no-op
	task, err := client.LoadCollection(ctx, milvusclient.NewLoadCollectionOption(postCollection))
	if err != nil {
		return nil, fmt.Errorf("milvus: fail to load the collection: %w", err)
	}
	if err := task.Await(ctx); err != nil {
		return nil, fmt.Errorf("milvus: fail to load the collection: %w", err)
	}
	return &milvusClient{client: client}, nil
}

func (c *milvusClient) UpsertPost(ctx context.Context, post IndexedPost) error {
	ctx, cancel := context.WithTimeout(ctx, callTimeout)
	defer cancel()
	if _, err := c.client.Upsert(ctx, upsertOption(post)); err != nil {
		return fmt.Errorf("milvus: fail to upsert a post: %w", err)
	}
	return nil
}

func (c *milvusClient) DeletePost(ctx context.Context, id uuid.UUID) error {
	ctx, cancel := context.WithTimeout(ctx, callTimeout)
	defer cancel()
	option := milvusclient.NewDeleteOption(postCollection).WithStringIDs("id", []string{id.String()})
	if _, err := c.client.Delete(ctx, option); err != nil {
		return fmt.Errorf("milvus: fail to delete a post: %w", err)
	}
	return nil
}

func (c *milvusClient) FindVector(ctx context.Context, id uuid.UUID) ([]float32, error) {
	ctx, cancel := context.WithTimeout(ctx, callTimeout)
	defer cancel()
	option := milvusclient.NewQueryOption(postCollection).
		WithIDs(column.NewColumnVarChar("id", []string{id.String()})).
		WithOutputFields("vector").
		WithConsistencyLevel(entity.ClBounded)
	found, err := c.client.Query(ctx, option)
	if err != nil {
		return nil, fmt.Errorf("milvus: fail to find a vector: %w", err)
	}
	if found.ResultCount == 0 {
		return nil, nil
	}
	vectors, ok := found.GetColumn("vector").(*column.ColumnFloatVector)
	if !ok {
		return nil, fmt.Errorf("milvus: the vector of a post isn't a float vector")
	}
	vector, err := vectors.Value(0)
	if err != nil {
		return nil, fmt.Errorf("milvus: fail to read a vector: %w", err)
	}
	return vector, nil
}

func (c *milvusClient) SearchRelated(ctx context.Context, relatedTo Related, excludedId uuid.UUID, limit int) ([]uuid.UUID, error) {
	found, err := c.search(ctx, searchOption(relatedTo.Vector, relatedFilter(relatedTo, excludedId), limit))
	if err != nil {
		return nil, err
	}
	ids := make([]uuid.UUID, len(found))
	for i, scored := range found {
		ids[i] = scored.Id
	}
	return ids, nil
}

func (c *milvusClient) SearchPlace(ctx context.Context, vector []float32, place Place, since time.Time, limit int) ([]ScoredId, error) {
	return c.search(ctx, searchOption(vector, recentPlaceFilter(place, since), limit, "role"))
}

func (c *milvusClient) search(ctx context.Context, option milvusclient.SearchOption) ([]ScoredId, error) {
	ctx, cancel := context.WithTimeout(ctx, callTimeout)
	defer cancel()
	results, err := c.client.Search(ctx, option)
	if err != nil {
		return nil, fmt.Errorf("milvus: fail to search posts: %w", err)
	}
	var found []ScoredId
	// one result for the one vector
	for _, result := range results {
		if result.Err != nil {
			return nil, fmt.Errorf("milvus: fail to search posts: %w", result.Err)
		}
		// nil when the search didn't ask for it
		roles := result.GetColumn("role")
		for i := range result.ResultCount {
			id, err := result.IDs.GetAsString(i)
			if err != nil {
				return nil, fmt.Errorf("milvus: fail to read a post id: %w", err)
			}
			parsed, err := uuid.Parse(id)
			if err != nil {
				return nil, fmt.Errorf("milvus has a post of id %s: %w", id, err)
			}
			// COSINE's, the larger the nearer
			scored := ScoredId{Id: parsed, Score: result.Scores[i]}
			if roles != nil {
				if scored.Role, err = roles.GetAsString(i); err != nil {
					return nil, fmt.Errorf("milvus: fail to read a post's role: %w", err)
				}
			}
			found = append(found, scored)
		}
	}
	return found, nil
}

func (c *milvusClient) Close(ctx context.Context) error {
	return c.client.Close(ctx)
}

func upsertOption(post IndexedPost) milvusclient.UpsertOption {
	return milvusclient.NewColumnBasedInsertOption(postCollection).
		WithVarcharColumn("id", []string{post.Id.String()}).
		WithVarcharColumn("user_id", []string{post.UserId.String()}).
		WithVarcharColumn("role", []string{post.Role}).
		WithColumns(
			column.NewColumnVarCharArray("countries", [][]string{post.Countries}),
			column.NewColumnVarCharArray("cities", [][]string{post.Cities}),
		).
		WithFloatVectorColumn("vector", Dimension, [][]float32{post.Vector})
}

// searchOption of filter "" is of every post. outputFields are read back with each post, besides its id and score
func searchOption(vector []float32, filter string, limit int, outputFields ...string) milvusclient.SearchOption {
	option := milvusclient.NewSearchOption(postCollection, limit, []entity.Vector{entity.FloatVector(vector)}).
		WithANNSField("vector").
		WithConsistencyLevel(entity.ClBounded).
		WithOutputFields(outputFields...)
	if filter != "" {
		option = option.WithFilter(filter)
	}
	return option
}

// relatedFilter writes strings as json does, as milvus reads them. the rest, like the viewer's own posts, the client
// hides
func relatedFilter(relatedTo Related, excludedId uuid.UUID) string {
	return fmt.Sprintf("id != %s and role == %s and %s",
		quoted(excludedId.String()), quoted(relatedTo.Role), placeFilter(Place{Country: relatedTo.Country, City: relatedTo.City}))
}

// recentPlaceFilter is of the place's posts made since: a v7 id starts with its millisecond, and milvus keeps the ids
// as their strings, which sort as the ids do
func recentPlaceFilter(place Place, since time.Time) string {
	filter := fmt.Sprintf("id >= %s", quoted(v7Since(since).String()))
	if placed := placeFilter(place); placed != "" {
		filter += " and " + placed
	}
	return filter
}

// v7Since is the smallest v7 id of the millisecond: every post id made since is at or above it. as kmeans.py's
// v7_cutoff and holidayfriend-server's v7_days_before
func v7Since(at time.Time) uuid.UUID {
	var id uuid.UUID
	// the millisecond, then version 7
	binary.BigEndian.PutUint64(id[:8], uint64(max(at.UnixMilli(), 0))<<16|0x7000)
	// variant 10, the rest zeros
	id[8] = 0x80
	return id
}

// placeFilter is "" for anywhere, with the inverted index of the place's field else
func placeFilter(place Place) string {
	switch {
	case place.Country == "":
		return ""
	case place.City == "":
		return fmt.Sprintf("ARRAY_CONTAINS(countries, %s)", quoted(place.Country))
	default:
		return fmt.Sprintf("ARRAY_CONTAINS(cities, %s)", quoted(indexedCity(place.Country, place.City)))
	}
}

func quoted(s string) string {
	b, _ := json.Marshal(s)
	return string(b)
}

func postSchema() *entity.Schema {
	varchar := func(name string, maxLength int64) *entity.Field {
		return entity.NewField().WithName(name).WithDataType(entity.FieldTypeVarChar).WithMaxLength(maxLength)
	}
	varchars := func(name string, maxLength int64) *entity.Field {
		return entity.NewField().
			WithName(name).
			WithDataType(entity.FieldTypeArray).
			WithElementType(entity.FieldTypeVarChar).
			WithMaxCapacity(dto.MaxPlaces).
			WithMaxLength(maxLength)
	}
	return entity.NewSchema().
		WithName(postCollection).
		WithDynamicFieldEnabled(false).
		WithField(varchar("id", 36).WithIsPrimaryKey(true)).
		WithField(varchar("user_id", 36)).
		WithField(varchar("role", 10)).
		WithField(varchars("countries", 2)).
		// bytes and not characters: a country, a colon and post_place's 100 characters of up to 4 bytes
		WithField(varchars("cities", 403)).
		WithField(entity.NewField().WithName("vector").WithDataType(entity.FieldTypeFloatVector).WithDim(Dimension))
}

// placeIndexFields are placeFilter's ARRAY_CONTAINS: an inverted index finds a place's posts without reading
// every post's places, so the search only goes over them
var placeIndexFields = []string{"countries", "cities"}

// postCollectionOption makes the collection with its indexes, the vector's as holidayfriend-server's rust one did
func postCollectionOption() milvusclient.CreateCollectionOption {
	options := []milvusclient.CreateIndexOption{
		milvusclient.NewCreateIndexOption(postCollection, "vector", index.NewAutoIndex(entity.COSINE)).
			WithIndexName("vector"),
	}
	for _, field := range placeIndexFields {
		options = append(options, placeIndexOption(field))
	}
	return milvusclient.NewCreateCollectionOption(postCollection, postSchema()).WithIndexOptions(options...)
}

// placeIndexOption is named as its field, as the vector's
func placeIndexOption(field string) milvusclient.CreateIndexOption {
	return milvusclient.NewCreateIndexOption(postCollection, field, index.NewInvertedIndex()).WithIndexName(field)
}

// createPlaceIndexes adds the place indexes a collection made before them hasn't. milvus builds them after: until then
// a filter reads the posts' places as it did without, so nothing waits for it
func createPlaceIndexes(ctx context.Context, client *milvusclient.Client) error {
	names, err := client.ListIndexes(ctx, milvusclient.NewListIndexOption(postCollection))
	if err != nil {
		return fmt.Errorf("milvus: fail to list the indexes: %w", err)
	}
	for _, field := range placeIndexFields {
		if slices.Contains(names, field) {
			continue
		}
		if _, err := client.CreateIndex(ctx, placeIndexOption(field)); err != nil {
			return fmt.Errorf("milvus: fail to create the %s index: %w", field, err)
		}
	}
	return nil
}
