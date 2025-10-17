// file: backend/voice/internal/helper/helper.go
package helpers

import (
	"context"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	voicepb "github.com/Shandyree/voice-ceritanya/proto/voice"
	"github.com/Shandyree/voice-ceritanya/internal/models"
)

func ExtractUserID(ctx context.Context) (string, error) {
	md, ok := metadata.FromIncomingContext(ctx)
	if !ok || len(md.Get("user-id")) == 0 {
		return "", status.Error(codes.Unauthenticated, "user-id missing or malformed metadata")
	}
	return md.Get("user-id")[0], nil
}

func VoicesToProtos(voices []models.Voice) []*voicepb.UserVoice {
    out := make([]*voicepb.UserVoice, len(voices))
    for i, v := range voices {
        tags := make([]*voicepb.VoiceTag, len(v.VoiceTag))
        for j, t := range v.VoiceTag {
            tags[j] = &voicepb.VoiceTag{Id: t.ID, Name: t.Name}
        }
        out[i] = &voicepb.UserVoice{
            Id:          v.ID,
            Name:        v.Name,
            Description: v.Description,
            Visibility:  v.Visibility,
            Tag:         tags,
        }
    }
    return out
}

func MapVisibilityToDB(v voicepb.Visibility) string {
	switch v {
	case voicepb.Visibility_PUBLIC:
		return "PUBLIC"
	case voicepb.Visibility_PRIVATE:
		return "PRIVATE"
	default:
		return "PRIVATE"
	}
}

func MapStatusToDB(status voicepb.VoiceStatus) string {
	switch status {
	case voicepb.VoiceStatus_STATUS_FAILED:
		return "FAILED"
	case voicepb.VoiceStatus_STATUS_PENDING:
		return "PENDING"
	case voicepb.VoiceStatus_STATUS_PROCESSING:
		return "PROCESSING"
	case voicepb.VoiceStatus_STATUS_PUBLISHED:
		return "PUBLISHED"
	case voicepb.VoiceStatus_STATUS_READY:
		return "READY"
	case voicepb.VoiceStatus_STATUS_BANNED:
		return "BANNED"
	default:
		return "PUBLISHED"
	}
}