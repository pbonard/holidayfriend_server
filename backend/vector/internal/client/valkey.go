package client

import (
	"backend/common"
	"context"
	"encoding/binary"
	"fmt"
	"log/slog"
	"math"
	"os"
	"strconv"
	"time"

	"github.com/google/uuid"
	"github.com/valkey-io/valkey-go"
)

// kmeansPrefix is airflow/kmeans/kmeans.py's KEY_PREFIX: a place's vectors are under it, a day's k-means of its
// recent posts
const kmeansPrefix = "holidayfriend:kmeans"

// kmeansPostsPrefix is of the posts a centroid found, under the place they were searched in and the centroid's index:
// recommended and related posts read them alike
const kmeansPostsPrefix = "holidayfriend:kmeans-posts"

// kmeansPostsTTL is how long a centroid's posts are kept: new posts show by then. the key is the index alone, so when a
// place's vectors change, the daily run's or ones it starts or stops borrowing, the posts of the old index's taste
// show this long at most, as the vectors themselves (vectorsCacheTTL)
const kmeansPostsTTL = 10 * time.Minute

// vectorsCacheTTL bounds the client side cache of a place's vectors, 128 KiB read for every recommended or related
// list. valkey says when a key is set again, this is in case it can't
const vectorsCacheTTL = 10 * time.Minute

// scoredIdSize is a post's id, its score as a little endian float32 and its role's byte
const scoredIdSize = 16 + 4 + 1

// a role's byte as it's kept, a post is a local's or a traveler's
const (
	localByte    = 0
	travelerByte = 1
)

// Kmeans is a place's vectors, each of Dimension numbers of length 1, the index of each its taste's
type Kmeans struct {
	Place   Place
	Vectors [][]float32
}

type ValkeyClient interface {
	// FindKmeans is the vectors of the most specific of the place, its country and global that has them, nil when
	// none has
	FindKmeans(ctx context.Context, place Place) (*Kmeans, error)
	// FindKmeansPosts is the posts of the place saved for the centroid of index, the nearest first. found is false
	// when there are none or they expired
	FindKmeansPosts(ctx context.Context, place Place, index int) (posts []ScoredId, found bool, err error)
	// SaveKmeansPosts keeps the posts of the place the centroid of index found for kmeansPostsTTL, none too
	SaveKmeansPosts(ctx context.Context, place Place, index int, posts []ScoredId) error
	Close()
}

type valkeyClient struct {
	client valkey.Client
}

// NewValkeyClient connects to valkey over tls with the VALKEY_* env of the config map, as my-server's services do
func NewValkeyClient() (ValkeyClient, error) {
	tlsConfig, err := common.CreateTLSConfig("", "", os.Getenv("VALKEY_CA_CERT_PATH"))
	if err != nil {
		return nil, fmt.Errorf("valkey: fail to create the tls config: %w", err)
	}
	tlsConfig.ServerName = os.Getenv("VALKEY_HOST")
	client, err := valkey.NewClient(valkey.ClientOption{
		InitAddress: []string{os.Getenv("VALKEY_ADDRESS")},
		TLSConfig:   tlsConfig,
		Username:    os.Getenv("VALKEY_USERNAME"),
		Password:    os.Getenv("VALKEY_PASSWORD"),
	})
	if err != nil {
		return nil, fmt.Errorf("valkey: fail to connect: %w", err)
	}
	return &valkeyClient{client: client}, nil
}

func (c *valkeyClient) FindKmeans(ctx context.Context, place Place) (*Kmeans, error) {
	for _, tried := range fallbackPlaces(place) {
		key := kmeansKey(tried)
		//client side caching
		raw, err := c.client.DoCache(ctx, c.client.B().Get().Key(key).Cache(), vectorsCacheTTL).AsBytes()
		if valkey.IsValkeyNil(err) {
			continue
		}
		if err != nil {
			return nil, fmt.Errorf("valkey: fail to get %s: %w", key, err)
		}
		vectors := decodeVectors(raw)
		if vectors == nil {
			slog.Warn("a place's vectors aren't of Dimension numbers each", "key", key, "bytes", len(raw))
			continue
		}
		return &Kmeans{Place: tried, Vectors: vectors}, nil
	}
	return nil, nil
}

func (c *valkeyClient) FindKmeansPosts(ctx context.Context, place Place, index int) ([]ScoredId, bool, error) {
	key := kmeansPostsKey(place, index)
	raw, err := c.client.Do(ctx, c.client.B().Get().Key(key).Build()).AsBytes()
	if valkey.IsValkeyNil(err) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, fmt.Errorf("valkey: fail to get %s: %w", key, err)
	}
	posts, ok := decodeScoredIds(raw)
	if !ok {
		slog.Warn("saved kmeans posts aren't of whole ids and scores", "key", key, "bytes", len(raw))
		return nil, false, nil
	}
	return posts, true, nil
}

func (c *valkeyClient) SaveKmeansPosts(ctx context.Context, place Place, index int, posts []ScoredId) error {
	key := kmeansPostsKey(place, index)
	command := c.client.B().Set().Key(key).Value(valkey.BinaryString(encodeScoredIds(posts))).Ex(kmeansPostsTTL).Build()
	if err := c.client.Do(ctx, command).Error(); err != nil {
		return fmt.Errorf("valkey: fail to set %s: %w", key, err)
	}
	return nil
}

func (c *valkeyClient) Close() {
	c.client.Close()
}

// fallbackPlaces is the place, then its country, then global: kmeans.py keys a city or a country only with posts
// enough, global always
func fallbackPlaces(place Place) []Place {
	var places []Place
	if place.Country != "" {
		if place.City != "" {
			places = append(places, place)
		}
		places = append(places, Place{Country: place.Country})
	}
	return append(places, Place{})
}

// placeSuffix is kmeans.py's country_key and city_key without the prefix, global for anywhere
func placeSuffix(place Place) string {
	switch {
	case place.Country == "":
		return "global"
	case place.City == "":
		return place.Country
	default:
		return place.Country + ":" + place.City
	}
}

func kmeansKey(place Place) string {
	return kmeansPrefix + ":" + placeSuffix(place)
}

// kmeansPostsKey is of the place's posts searched with the centroid of index
func kmeansPostsKey(place Place, index int) string {
	return kmeansPostsPrefix + ":" + placeSuffix(place) + ":" + strconv.Itoa(index)
}

// decodeVectors is of kmeans.py's encode: the vectors' little endian float32s one after the other. nil when
// they aren't whole vectors of Dimension numbers
func decodeVectors(raw []byte) [][]float32 {
	const size = Dimension * 4
	if len(raw) == 0 || len(raw)%size != 0 {
		return nil
	}
	vectors := make([][]float32, len(raw)/size)
	for i := range vectors {
		centroid := make([]float32, Dimension)
		for j := range centroid {
			centroid[j] = math.Float32frombits(binary.LittleEndian.Uint32(raw[i*size+j*4:]))
		}
		vectors[i] = centroid
	}
	return vectors
}

// encodeScoredIds is each post's 16 bytes, then its score's little endian float32, then its role's byte: a role
// other than local's is kept as a traveler's
func encodeScoredIds(posts []ScoredId) []byte {
	raw := make([]byte, 0, len(posts)*scoredIdSize)
	for _, post := range posts {
		raw = append(raw, post.Id[:]...)
		raw = binary.LittleEndian.AppendUint32(raw, math.Float32bits(post.Score))
		role := byte(travelerByte)
		if post.Role == "local" {
			role = localByte
		}
		raw = append(raw, role)
	}
	return raw
}

// decodeScoredIds of none is none, not false: a centroid that found nothing is saved as that
func decodeScoredIds(raw []byte) ([]ScoredId, bool) {
	if len(raw)%scoredIdSize != 0 {
		return nil, false
	}
	posts := make([]ScoredId, len(raw)/scoredIdSize)
	for i := range posts {
		entry := raw[i*scoredIdSize:]
		var role string
		switch entry[20] {
		case localByte:
			role = "local"
		case travelerByte:
			role = "traveler"
		default:
			return nil, false
		}
		posts[i] = ScoredId{
			Id:    uuid.UUID(entry[:16]),
			Score: math.Float32frombits(binary.LittleEndian.Uint32(entry[16:])),
			Role:  role,
		}
	}
	return posts, true
}
