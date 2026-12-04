package service

import (
	"backend/vector/internal/dto"
	"context"
	"strings"

	"github.com/google/uuid"
)

// profileSlot is user_taste's slot of the profile's vector, 1..3 are the behavioral ones
const profileSlot = 0

// profileStrength is how much the profile's vector counts: what a person says they like, in full
const profileStrength = 1.0

func (s *service) IndexProfile(ctx context.Context, userId uuid.UUID) error {
	profile, err := s.profileClient.GetProfile(ctx, userId)
	if err != nil {
		return err
	}
	text := profileText(profile)
	// gone, or nothing answered: no taste to say
	if text == "" {
		return s.profileClient.DeleteTaste(ctx, userId, profileSlot)
	}
	vector, err := s.embeddingClient.Embed(ctx, text)
	if err != nil {
		return err
	}
	return s.profileClient.SaveTaste(ctx, userId, profileSlot, vector, profileStrength)
}

// profileText is the answered fields, each after the web app's label of it: an answer like "Seoul" says more with
// what it answers. "" when none is answered
func profileText(profile *dto.Profile) string {
	if profile == nil {
		return ""
	}
	fields := []struct{ label, value string }{
		{"About me", profile.AboutMe},
		{"Languages I speak", profile.Languages},
		{"I'm obsessed with", profile.Obsession},
		{"My favorite local spot", profile.LocalSpot},
		{"Best trip so far", profile.BestTrip},
		{"Where I've always wanted to go", profile.DreamDestination},
		{"My fun fact", profile.FunFact},
	}
	var lines []string
	for _, field := range fields {
		if value := strings.TrimSpace(field.value); value != "" {
			lines = append(lines, field.label+": "+value)
		}
	}
	return strings.Join(lines, "\n")
}
