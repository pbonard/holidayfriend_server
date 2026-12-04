package dto

import "github.com/google/uuid"

// MaxPlaces is the most cities a post has, holidayfriend-server's MAX_PLACES. the milvus collection is made with it
const MaxPlaces = 10

// Place is one of the cities of the web app's list
type Place struct {
	// ISO 3166-1 alpha-2
	Country string `json:"country"`
	City    string `json:"city"`
}

// Post is what of a post is indexed
type Post struct {
	Id     uuid.UUID
	UserId uuid.UUID
	Role   string
	Title  string
	Body   string
	Places []Place
}

// Profile is what of a profile says what a person likes, each "" when unanswered
type Profile struct {
	AboutMe          string
	Languages        string
	Obsession        string
	LocalSpot        string
	BestTrip         string
	DreamDestination string
	FunFact          string
}
