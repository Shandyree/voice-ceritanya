// file : backend/voice/internal/server/server.go
package server

import (
	"context"
	"errors"
	"fmt"
	"log"
	"time"

	"github.com/Shandyree/voice-ceritanya/internal/database"
	"github.com/Shandyree/voice-ceritanya/internal/event"
	"github.com/Shandyree/voice-ceritanya/internal/models"
	"gorm.io/gorm"

	helpers "github.com/Shandyree/voice-ceritanya/internal/helper"
	"github.com/Shandyree/voice-ceritanya/internal/services"
	mediapb "github.com/Shandyree/voice-ceritanya/proto/media"
	voicepb "github.com/Shandyree/voice-ceritanya/proto/voice"
	eventpb "github.com/Shandyree/voice-ceritanya/proto/voice/event"

	"github.com/golang-jwt/jwt/v5"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type Server struct {
	voicepb.UnimplementedVoiceServiceServer // Recommended for forward compatibility
	DB                                      *database.Repository
	JWTSecret                               string
	EventPublisher                          *event.Publisher
	MediaClient                           mediapb.MediaServiceClient
	Cache                                 *helpers.RedisCache // Redis cache instead of simple cache
}

// You can add methods to implement the gRPC service here.

func (s *Server) CreateVoiceSession(ctx context.Context, req *voicepb.CreateVoiceSessionRequest) (*voicepb.CreateVoiceSessionResponse, error) {
	start := time.Now()
	defer helpers.LogGRPCCall("Create Voice Session", req, start)

	userID, err := helpers.ExtractUserID(ctx)
	if err != nil {
		return nil, err
	}

	log.Printf("--- %s try to CreateCharacter ---", userID)

	newSessionId, err := s.DB.CreateVoiceSession(ctx, userID, req.ObjectKey, 24*time.Hour)
	if err != nil {
		helpers.LogGRPCError("Create Voice Session", err, req)
		return nil, err
	}

	WsToken, err := services.GenerateJWT(userID, newSessionId, s.JWTSecret)
	if err != nil {
		helpers.LogGRPCError("Create Voice Session", err, req)
		return nil, status.Errorf(codes.Internal, "failed to generate access token: %v", err)
	}

	return &voicepb.CreateVoiceSessionResponse{
		WsToken: WsToken,
		Session: newSessionId,
	}, nil
}

func (s *Server) ValidateCreateSession(ctx context.Context, req *voicepb.ValidateCreateSessionRequest) (*voicepb.ValidateCreateSessionResponse, error) {
	start := time.Now()
	defer helpers.LogGRPCCall("Validate Create Session", req, start)

	claims := jwt.MapClaims{}
	// Parse and validate JWT
	token, err := jwt.ParseWithClaims(req.WsToken, claims, func(token *jwt.Token) (interface{}, error) {
		// enforce signing method
		if _, ok := token.Method.(*jwt.SigningMethodHMAC); !ok {
			return nil, errors.New("unexpected signing method")
		}
		return []byte(s.JWTSecret), nil // s.jwtSecret should be your configured secret
	})
	if err != nil || !token.Valid {
		log.Printf("Invalid token: %v", err)
		return &voicepb.ValidateCreateSessionResponse{
			IsValid:   false,
			SessionId: "",
		}, nil
	}

	// Extract claims
	userID, _ := claims["sub"].(string)
	sessionID, _ := claims["Session"].(string)

	// Compare with request
	if userID != req.UserId {
		log.Printf("Token account mismatch: token=%s req=%s", userID, req.UserId)
		return &voicepb.ValidateCreateSessionResponse{
			IsValid:   false,
			SessionId: "",
		}, nil
	}

	log.Printf("Successfully validated token for Account=%s Session=%s", userID, sessionID)
	return &voicepb.ValidateCreateSessionResponse{
		IsValid:   true,
		SessionId: sessionID,
	}, nil
}

func (s *Server) StartVoiceProcessing(ctx context.Context, req *voicepb.StartVoiceProcessingRequest) (*emptypb.Empty, error) {
	start := time.Now()
	defer helpers.LogGRPCCall("Start Voice Processing", req, start)

	// This is the core validation step.
	tempKey, err := s.DB.FindAndValidateSessionId(ctx, req.UserId, req.SessionId)
	if err != nil {
		// Now, handle the errors and return them to the gateway.
		switch {
		case errors.Is(err, database.ErrSessionNotFound):
			helpers.LogGRPCError("Start Voice Processing", err, req)
			return nil, status.Errorf(codes.NotFound, "session %s not found", req.SessionId)

		case errors.Is(err, database.ErrUnauthorized):
			helpers.LogGRPCError("Start Voice Processing", err, req)
			return nil, status.Errorf(codes.PermissionDenied, "you do not have permission to access this session")

		default:
			helpers.LogGRPCError("Start Voice Processing", err, req)
			return nil, status.Errorf(codes.Internal, "a database error occurred")
		}
	}

	// This block only runs if validation was successful.
	log.Printf("Session %s validated successfully for account %s. Publishing job.", req.SessionId, req.UserId)
	event := &eventpb.VoiceAudioProcessedEvent{
        AccountId: req.UserId,
        Audiokey:  tempKey,
        SessionId: req.SessionId,
    }
    body, err := proto.Marshal(event)
	
    if err != nil {
        helpers.LogGRPCError("Start Voice Processing: marshal failed", err, req)
        return nil, status.Errorf(codes.Internal, "failed to prepare event message")
    }
	err = s.EventPublisher.PublishWithRetry(ctx, "voice_events", "voice.audio.processed", body, 4)
    if err != nil {
        helpers.LogGRPCError("Start Voice Processing: failed to publish event", err, req)
        // This is crucial: inform the caller that the job could not be queued.
        return nil, status.Errorf(codes.Internal, "failed to queue voice for processing, please try again")
    }

    log.Printf("Successfully published event: voice.audio.processed (attempt 1)") // You can adjust this log

    return &emptypb.Empty{}, nil
}

// func (s *Server) publishVoiceProcessingRequestedEvent(accountID, originalKey, sessionId string) {
// 	event := &eventpb.VoiceAudioProcessedEvent{
// 		AccountId: accountID,
// 		Audiokey:  originalKey,
// 		SessionId: sessionId,
// 	}

// 	// Fire async publish with retries handled by EventService
// 	s.EventService.PublishEventAsync(
// 		context.Background(),
// 		"voice_events",
// 		"voice.audio.processed",
// 		event,
// 	)
// }

func (s *Server) GetVoicePreviewDetails(ctx context.Context, req *voicepb.GetVoicePreviewDetailsRequest) (*voicepb.GetVoicePreviewDetailsResponse, error) {
	start := time.Now()
	defer helpers.LogGRPCCall("Get Voice Preview Details", req, start)

	userID, err := helpers.ExtractUserID(ctx)
	if err != nil {
		return nil, err
	}

	log.Printf("--- %s try to GetVoicePreviewDetails ---", userID)
	// 1. Validate ownership and get the processed audio key from the session table.
	// We need a new database function for this.
	processedAudioKey, err := s.DB.GetSessionDetails(ctx, userID, req.SessionId)
	if err != nil {
		switch {
		case errors.Is(err, database.ErrSessionNotFound):
			return nil, status.Errorf(codes.NotFound, "session %s not found", req.SessionId)
		case errors.Is(err, database.ErrUnauthorized):
			return nil, status.Errorf(codes.PermissionDenied, "you do not have permission to access this session")
		default:
			log.Printf("Internal DB error while getting session details for %s: %v", req.SessionId, err)
			return nil, status.Errorf(codes.Internal, "a database error occurred")
		}
	}

	// 2. Generate a new JWT specifically for the TTS WebSocket.
	// This token authorizes the user for the TTS preview flow only.
	ttsToken, err := services.GenerateTTS_JWT(userID, req.SessionId, s.JWTSecret)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "failed to generate TTS token: %v", err)
	}

	return &voicepb.GetVoicePreviewDetailsResponse{
		TtsToken:          ttsToken,
		ProcessedAudioKey: processedAudioKey,
	}, nil
}

func (s *Server) GenerateTTSPreview(ctx context.Context, req *voicepb.GenerateTTSPreviewRequest) (*emptypb.Empty, error) {
	start := time.Now()
	defer helpers.LogGRPCCall("Generate TTS Preview", req, start)

	userID, err := helpers.ExtractUserID(ctx)
	if err != nil {
		return nil, err
	}
	// 1. Validate ownership and get the processed audio key.
	// We'll reuse the logic from GetVoicePreviewDetails.
	processedAudioKey, err := s.DB.GetSessionDetails(ctx, userID, req.SessionId)
	if err != nil {
		helpers.LogGRPCError("Generate TTS Preview", err, req)
		return nil, err // The gateway will translate this for the client
	}

	// 2. Publish the job to RabbitMQ for the Media service to process.
	event := &eventpb.TTSGenerationRequestEvent{
		SessionId:         req.SessionId,
		AccountId:         userID,
		ProcessedAudioKey: processedAudioKey,
		Text:              req.Text,
		TextHash: req.Text,
		JobId:             req.JobId,    // <-- Pass it on
		RedisKey:          req.RedisKey, // <-- Pass it on
	}
    body, err := proto.Marshal(event)
	
    if err != nil {
        helpers.LogGRPCError("Start generating tts: marshal failed", err, req)
        return nil, status.Errorf(codes.Internal, "failed to prepare event message")
    }
	err = s.EventPublisher.PublishWithRetry(ctx, "tts_jobs", "tts.generate.request", body, 4)
    if err != nil {
        helpers.LogGRPCError("Start generating tts: failed to publish event", err, req)
        // This is crucial: inform the caller that the job could not be queued.
        return nil, status.Errorf(codes.Internal, "failed to queue voice for generating tts, please try again")
    }

    log.Printf("Successfully published event: tts.generate.request (attempt 1)") // You can adjust this log
	
	// 3. Return immediately. The client will get the result on the WebSocket.
	return &emptypb.Empty{}, nil
}


func (s *Server) CreateVoice(ctx context.Context, req *voicepb.CreateVoiceRequest) (*voicepb.CreateVoiceResponse, error) {
	defer helpers.LogGRPCCall("Create Voice", req, time.Now())

	userID, err := helpers.ExtractUserID(ctx)
	if err != nil {
		return nil, err
	}

	visibilityDB := helpers.MapVisibilityToDB(req.Visibility)
	statusDB := helpers.MapStatusToDB(req.Status)

	tags := make([]models.VoiceTag, 0, len(req.Tags))
	for _, t := range req.Tags {
		tags = append(tags, models.VoiceTag{
			ID:   t.Id,
			Name: t.Name,
		})
	}

	// Finalize the voice in one transaction
	newVoiceID, processedAudioKey, permanentKey, err := s.DB.FinalizeVoice(
		ctx,
		userID,
		req.SessionId,   
		req.AccountId,
		visibilityDB,
		statusDB,
		&models.Voice{
			Name:        req.Name,
			Description: req.Description,
			Status:      statusDB,      
			Visibility:  visibilityDB,
			VoiceTag: tags,  
		},
	)
	if err != nil {
		helpers.LogGRPCError("Create Voice", err, req)
		return nil, err
	}

	// Publish event so media service moves the file
	event := &eventpb.VoiceCreatedEvent{
		VoiceId:           newVoiceID,
		AccountId:         userID,
		ProcessedAudioKey: processedAudioKey,
		PermanentKey: permanentKey,
	}
    body, err := proto.Marshal(event)
	
    if err != nil {
        helpers.LogGRPCError("Start created voice: marshal failed", err, req)
        return nil, status.Errorf(codes.Internal, "failed to prepare event message")
    }
	err = s.EventPublisher.PublishWithRetry(ctx, "voice_events", "voice.created", body, 4)
    if err != nil {
        helpers.LogGRPCError("Start created voice: failed to publish event", err, req)
        // This is crucial: inform the caller that the job could not be queued.
        return nil, status.Errorf(codes.Internal, "failed to queue voice for generating tts, please try again")
    }

    log.Printf("Successfully published event: tts.generate.request (attempt 1)") // You can adjust this log
	
	log.Printf("Successfully created voice %s for account %s", newVoiceID, req.AccountId)

	return &voicepb.CreateVoiceResponse{
		Voiceid: newVoiceID,
	}, nil
}

func (s *Server) GetVoiceUserList(
    ctx context.Context,
    req *voicepb.GetVoiceUserListRequest,
) (*voicepb.GetVoiceProfileListResponse, error) {

    voices, meta, err := s.DB.GetProfileVoiceListWithMeta(ctx,
        req.Query, req.Page, req.Limit, req.Sortby, req.Order, req.UserId)
    if err != nil {
        return nil, err
    }

    return &voicepb.GetVoiceProfileListResponse{
        Voices:      helpers.VoicesToProtos(voices), // ← now compiles
        CurrentPage: meta.Page,
        TotalPages:  meta.TotalPages,
        Meta: &voicepb.PaginationMeta{
            Page:       meta.Page,
            Limit:      meta.Limit,
            TotalItems: meta.TotalItems,
            TotalPages: meta.TotalPages,
            HasNext:    meta.HasNext,
        },
    }, nil
}

func (s *Server) GetVoiceProfileList(
    ctx context.Context,
    req *voicepb.GetVoiceProfileListRequest,
) (*voicepb.GetVoiceProfileListResponse, error) {

    userID, err := helpers.ExtractUserID(ctx)
    if err != nil {
        return nil, err
    }

    voices, meta, err := s.DB.GetProfileVoiceListWithMeta(ctx,
        req.Query, req.Page, req.Limit, req.Sortby, req.Order, userID)
    if err != nil {
        return nil, err
    }

    return &voicepb.GetVoiceProfileListResponse{
        Voices:      helpers.VoicesToProtos(voices), // ← now compiles
        CurrentPage: meta.Page,
        TotalPages:  meta.TotalPages,
        Meta: &voicepb.PaginationMeta{
            Page:       meta.Page,
            Limit:      meta.Limit,
            TotalItems: meta.TotalItems,
            TotalPages: meta.TotalPages,
            HasNext:    meta.HasNext,
        },
    }, nil
}

func (s *Server) GetVoicePopularTag(ctx context.Context, req *emptypb.Empty) (*voicepb.ReturnListOfTag, error) {
	start := time.Now()
	defer helpers.LogGRPCCall("Get Voice Popular Tag", req, start)
	
	tags, err := s.DB.ReturnPopularTag(ctx)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "failed to get popular tags: %v", err)
	}
	
	// Pre-allocate slice to avoid multiple allocations
	resp := &voicepb.ReturnListOfTag{
		Tags: make([]*voicepb.VoiceTag, 0, len(tags)),
	}
	
	for _, t := range tags {
		resp.Tags = append(resp.Tags, &voicepb.VoiceTag{
			Id:   t.ID,
			Name: t.Name,
		})
	}
	
	return resp, nil
}

func (s *Server) SearchVoiceTag(ctx context.Context, req *voicepb.SearchVoiceTagRequest) (*voicepb.ReturnListOfTag, error) {
	start := time.Now()
	defer helpers.LogGRPCCall("Search Voice Tag", req, start)

	userID, err := helpers.ExtractUserID(ctx)
	if err != nil {
		return nil, err
	}

	log.Printf("--- %s try to Search Voice Tag ---", userID)

	tags, err := s.DB.SearchTags(ctx, req.Query, int(req.Limit))
	if err != nil {
		helpers.LogGRPCError("Search Voice Tag", err, req)
		return nil, status.Errorf(codes.Internal, "failed to search tags: %v", err)
	}

	resp := &voicepb.ReturnListOfTag{}
	for _, t := range tags {
		resp.Tags = append(resp.Tags, &voicepb.VoiceTag{
			Id:   t.ID,
			Name: t.Name,
		})
	}
	return resp, nil
}

func (s *Server) AddVoiceTag(ctx context.Context,
	req *voicepb.AddTagName) (*voicepb.ResponseMessage, error) {
	start := time.Now()
	defer helpers.LogGRPCCall("Add Voice Tag", req, start)

	userID, err := helpers.ExtractUserID(ctx)
	if err != nil {
		return nil, err
	}

	log.Printf("--- %s try to Search Voice Tag---", userID)

	newTagRequestID, err := s.DB.InsertTagRequestIfNotPending(ctx, req.Name, userID)
	if err != nil {
		helpers.LogGRPCError("Add Voice Tag", err, req)
		return nil, err
	}

	log.Printf("Successfully requested tag %s by account %s", newTagRequestID, userID)
	return &voicepb.ResponseMessage{
		Message: "Tag request submitted successfully",
	}, nil
}

func (s *Server) AdminListTag(ctx context.Context,
	req *voicepb.AdminListTagRequest) (*voicepb.AdminListTagResponse, error) {
	start := time.Now()
	defer helpers.LogGRPCCall("Admin List Tag", req, start)

	// ---- auth check (keep your existing) ----
	_, err := helpers.ExtractUserID(ctx)
	if err != nil {
		helpers.LogGRPCError("Admin List Tag", err, req)
		return nil, err
	}

	// ---- delegate to repo ----
	tags, meta, err := s.DB.AdminListTag(ctx,
		req.Query,
		req.Page, req.Limit,
		req.Sortby, req.Order)
	if err != nil {
		helpers.LogGRPCError("Admin List Tag", err, req)
		return nil, status.Error(codes.Internal, "failed to list tags")
	}

	// ---- map to proto ----
	protoTags := make([]*voicepb.AdminTagList, len(tags))
	for i, t := range tags {
		protoTags[i] = &voicepb.AdminTagList{
			Id:      t.ID,
			Name:    t.Name,
			Usage:   int32(t.UsageCount),
			Created: timestamppb.New(t.CreatedAt),
		}
	}

	return &voicepb.AdminListTagResponse{
		Tags:        protoTags,
		CurrentPage: meta.Page,
		TotalPages:  meta.TotalPages,
		Meta: &voicepb.PaginationMeta{
            Page:       meta.Page,
            Limit:      meta.Limit,
            TotalItems: meta.TotalItems,
            TotalPages: meta.TotalPages,
            HasNext:    meta.HasNext,
        },
	}, nil
}

func (s *Server) AdminTagCreate(ctx context.Context,
    req *voicepb.AddTagName) (*voicepb.ResponseMessage, error) {

    defer helpers.LogGRPCCall("AdminTagCreate", req, time.Now())

    userID, err := helpers.ExtractUserID(ctx)
    if err != nil {
        return nil, err // already gRPC-status
    }

    if _, err := s.DB.InsertTagAsAdmin(ctx, req.Name); err != nil {
        return nil, err // already gRPC-status
    }

    log.Printf("tag %q created by account %s", req.Name, userID)
    return &voicepb.ResponseMessage{Message: "Tag created successfully"}, nil
}

func (s *Server) AdminUpdateTag(ctx context.Context,
	req *voicepb.AdminUpdateTagRequest) (*voicepb.AdminUpdateTagResponse, error) {

	defer helpers.LogGRPCCall("Admin Update Tag", req, time.Now())

	userID, err := helpers.ExtractUserID(ctx)
	if err != nil {
		return nil, err
	}

	updatedName, err := s.DB.RenameTag(ctx, req.Id, req.Name)
	if err != nil {
		return nil, err // already gRPC-status typed
	}

	log.Printf("admin %s: renamed tag %s → %s", userID, req.Id, updatedName)
	return &voicepb.AdminUpdateTagResponse{
		Id:   req.Id,
		Name: updatedName,
	}, nil
}

func (s *Server) AdminDeleteTag(ctx context.Context,
	req *voicepb.AdminDeleteTagRequest) (*voicepb.ResponseMessage, error) {

	defer helpers.LogGRPCCall("Admin Delete Tag", req, time.Now())

	userID, err := helpers.ExtractUserID(ctx)
	if err != nil {
		return nil, err
	}

	if err := s.DB.DeleteTag(ctx, req.GetId()); err != nil {
		return nil, err // already gRPC-status typed
	}

	log.Printf("admin %s: deleted tag %s", userID, req.Id)
	return &voicepb.ResponseMessage{Message: "tag deleted"}, nil
}

func (s *Server) AdminDeleteTagBulk(ctx context.Context,
	req *voicepb.AdminDeleteTagBulkRequest) (*voicepb.ResponseMessage, error) {
	
	defer helpers.LogGRPCCall("Admin Delete Tag BULK", req, time.Now())

	// ---- auth check (keep your existing) ----
	userID, err := helpers.ExtractUserID(ctx)
	if err != nil {
		return nil, err
	}

	log.Printf("--- %s attempts to bulk-delete tags ---", userID)


	n, err := s.DB.DeleteTagsBulk(ctx, req.Ids)
	if err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, status.Errorf(codes.NotFound,
				"some tag IDs not found (deleted %d/%d)", n, len(req.Ids))
		}
		log.Printf("bulk delete failed: %v", err)
		return nil, status.Error(codes.Internal, "failed to bulk-delete tags")
	}

	return &voicepb.ResponseMessage{
	Message: fmt.Sprintf("deleted %d tag(s)", n),
	}, nil
}

func (s *Server) AdminListRequestTag(ctx context.Context,
	req *voicepb.AdminListTagRequest) (*voicepb.AdminListRequestTagResponse, error) {

	start := time.Now()
	defer helpers.LogGRPCCall("Admin List Request Tag", req, start)


	// ---- auth check (keep your existing) ----
	_, err := helpers.ExtractUserID(ctx)
	if err != nil {
		helpers.LogGRPCError("Admin List Tag", err, req)
		return nil, err
	}

	// ---- delegate to repo ----
	tags, meta, err := s.DB.AdminListRequestTag(ctx,
		req.Query,
		req.Page, req.Limit,
		req.Sortby, req.Order)
	if err != nil {
		log.Printf("AdminListRequestTag repo error: %v", err)
		return nil, status.Error(codes.Internal, "failed to list tags")
	}
	// --- map to proto ----
	protoTags := make([]*voicepb.AdminRequestTagList, len(tags))
	for i, t := range tags {
		var lastReq string
		if t.LastRequestAt != nil {
			lastReq = t.LastRequestAt.Format("2006-01-02 15:04:05")
		}
		// -
		protoTags[i] = &voicepb.AdminRequestTagList{
			Id:            t.ID,
			Name:          t.Name,
			Status:        string(t.Status),
			RequestCount:  int32(t.RequestCount),
			LastRequestAt: lastReq,
		}
	}

	return &voicepb.AdminListRequestTagResponse{
		Tags:        protoTags,
		CurrentPage: meta.Page,
		TotalPages:  meta.TotalPages,
		Meta: &voicepb.PaginationMeta{
            Page:       meta.Page,
            Limit:      meta.Limit,
            TotalItems: meta.TotalItems,
            TotalPages: meta.TotalPages,
            HasNext:    meta.HasNext,
        },
	}, nil
}
