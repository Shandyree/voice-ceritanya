// file: backend/voice/internal/database/gorm.go
package database

import (
	"context"
	"errors"

	"fmt"
	"strings"
	"time"

	helpers "github.com/Shandyree/voice-ceritanya/internal/helper"
	"github.com/Shandyree/voice-ceritanya/internal/models"
	"github.com/lucsky/cuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

// Repository holds the GORM database connection.
type Repository struct {
	DB *gorm.DB
	Cache helpers.RedisCache
}

type PaginationMeta struct {
	Page       int32 `json:"page"`
	Limit      int32 `json:"limit"`
	TotalItems int64 `json:"total_items"`
	TotalPages int32 `json:"total_pages"`
	HasNext    bool  `json:"has_next"`
}

// NewRepository creates a new database repository using GORM.
func NewRepository(databaseUrl string, cache *helpers.RedisCache) (*Repository, error) {
	db, err := gorm.Open(postgres.Open(databaseUrl), &gorm.Config{})
	if err != nil {
		return nil, err
	}

	return &Repository{DB: db, Cache:*cache}, nil
}

// func normalisedName(n string) string {
// 	return strings.ToLower(strings.TrimSpace(n))
// }

// AutoMigrate can be used to ensure the schema is up to date.
// Be cautious with this in production.
func (r *Repository) AutoMigrate() error {
	// NEW: Helper function to create an ENUM type idempotently.
	// It checks if the type exists before trying to create it.
	ensureEnumType := func(typ string, values []string) string {
		// Quote each value and join them into a comma-separated string for the ENUM definition.
		// e.g., "'PENDING','PROCESSING','FAILED'"
		quotedValues := make([]string, len(values))
		for i, v := range values {
			quotedValues[i] = fmt.Sprintf("'%s'", v)
		}
		valuesString := strings.Join(quotedValues, ", ")

		// This DO block checks for the type's existence in pg_type.
		// If it doesn't exist, it executes CREATE TYPE.
		return fmt.Sprintf(`
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_type WHERE typname = '%[1]s') THEN
        CREATE TYPE %[1]s AS ENUM (%[2]s);
    END IF;
END $$;`, typ, valuesString)
	}

	// REVISED: Define your enums and their complete list of values here.
	enumsToCreate := map[string][]string{
		"voice_status": {
			"PENDING",
			"PROCESSING",
			"FAILED",
			"READY",
			"PUBLISHED",
			"BANNED",
		},
		"voice_visibility": {
			"PUBLIC",
			"UNLISTED",
			"PRIVATE",
		},
	}

	// Loop through the map and execute the creation query for each enum.
	for typeName, values := range enumsToCreate {
		query := ensureEnumType(typeName, values)
		if err := r.DB.Exec(query).Error; err != nil {
			return fmt.Errorf("failed to ensure enum type '%s': %w", typeName, err)
		}
	}

	// Run GORM migrations AFTER the custom types are guaranteed to exist.
	// GORM models like 'models.Voice' will depend on these types.
	if err := r.DB.AutoMigrate(
		&models.Voice{},
		&models.VoiceTag{},
		&models.CharacterUse{},
		&models.VoicePreviewSession{},
	); err != nil {
		return fmt.Errorf("failed to run automigrate: %w", err)
	}

	// Your custom indexes can remain here, uncommented when needed.

	return nil
}

// r.DB.Exec(`DROP TYPE IF EXISTS voice_status CASCADE;`)
// r.DB.Exec(`DROP TYPE IF EXISTS voice_visibility CASCADE;`)
func (r *Repository) CreateVoiceSession(ctx context.Context, userId, key string, ttl time.Duration) (string, error) {
	id := cuid.New()
	now := time.Now().UTC()
	session := models.VoicePreviewSession{
		ID:        id,
		UserId:    userId,
		TempKey:   key,
		CreatedAt: now,
		ExpiredAt: now.Add(ttl),
	}
	if err := r.DB.WithContext(ctx).Create(&session).Error; err != nil {
		if strings.Contains(err.Error(), "23505") {
			return "", status.Errorf(codes.AlreadyExists, "session already exists: %s", id)
		}
		return "", err
	}
	return id, nil
}

var (
	ErrSessionNotFound = errors.New("voice preview session not found")
	ErrUnauthorized    = errors.New("account does not own this session")
)

var seedNames = []string{
	"feminine", "masculine", "androgynous", "narrative",
	"raspy", "warm", "energetic", "calm",
	"mysterious", "comedic", "wise", "heroic",
}

func (r *Repository) SeedTags() error {
	tags := []models.VoiceTag{
		{Name: "feminine"},
		{Name: "masculine"},
		{Name: "androgynous"},
		{Name: "narrative"},
		{Name: "breathy"},
		{Name: "raspy"},
		{Name: "warm"},
		{Name: "energetic"},
		{Name: "calm"},
		{Name: "mysterious"},
		{Name: "comedic"},
		{Name: "wise"},
		{Name: "heroic"},
	}

	for _, tag := range tags {
		if err := r.DB.Clauses(clause.OnConflict{
			// FIX: Target the unique constraint by its name instead of the column.
			Columns:   []clause.Column{{Name: "name"}}, // unique column
			DoNothing: true,
		}).Create(&tag).Error; err != nil {
			return fmt.Errorf("failed to seed tag %s: %w", tag.Name, err)
		}
	}
	return nil
}

const (
	popularTagsCacheKey = "voice:popular_tags"
	popularTagsCacheTTL = 24 * time.Hour // Cache for 24 hours
)

// InitializePopularTags should be called once at application startup
// This loads popular tags from DB and caches them in Redis
func (r *Repository) InitializePopularTags(ctx context.Context) error {
	var tags []models.VoiceTag
	err := r.DB.WithContext(ctx).
		Where("name IN ?", seedNames).
		Find(&tags).Error

	if err != nil {
		return fmt.Errorf("failed to load popular tags from DB: %w", err)
	}

	// Cache in Redis
	if err := r.Cache.SetJSON(ctx, popularTagsCacheKey, tags, popularTagsCacheTTL); err != nil {
		return fmt.Errorf("failed to cache popular tags: %w", err)
	}

	return nil
}

func (r *Repository) RefreshPopularTagsCache(ctx context.Context) error {
	var tags []models.VoiceTag
	err := r.DB.WithContext(ctx).
		Where("name IN ?", seedNames).
		Find(&tags).Error

	if err != nil {
		return fmt.Errorf("failed to load popular tags from DB: %w", err)
	}

	if err := r.Cache.SetJSON(ctx, popularTagsCacheKey, tags, popularTagsCacheTTL); err != nil {
		return fmt.Errorf("failed to update cache: %w", err)
	}

	return nil
}

// InvalidatePopularTagsCache removes popular tags from cache
// Call this when tags are modified
func (r *Repository) InvalidatePopularTagsCache(ctx context.Context) error {
	return r.Cache.Delete(ctx, popularTagsCacheKey)
}

func (r *Repository) FindAndValidateSessionId(
	ctx context.Context,
	accountId string,
	sessionId string,
) (string, error) {
	var voicepreview models.VoicePreviewSession
	result := r.DB.WithContext(ctx).
		Where("id = ?", sessionId).
		First(&voicepreview)

	if result.Error != nil {
		if errors.Is(result.Error, gorm.ErrRecordNotFound) {
			return "", ErrSessionNotFound
		}
		return "", result.Error // DB error
	}

	if accountId != voicepreview.UserId {
		return "", ErrUnauthorized
	}

	return voicepreview.TempKey, nil
}

func (r *Repository) GetSessionDetails(ctx context.Context, userId string, sessionId string) (string, error) {
	var session models.VoicePreviewSession
	result := r.DB.WithContext(ctx).
		Where("id = ?", sessionId).
		First(&session)

	if result.Error != nil {
		if errors.Is(result.Error, gorm.ErrRecordNotFound) {
			return "", ErrSessionNotFound
		}
		return "", result.Error // DB error
	}

	if userId != session.UserId {
		return "", ErrUnauthorized
	}

	processedAudioKey := fmt.Sprintf("voices/%s/%s-preview.wav", session.UserId, session.ID)

	return processedAudioKey, nil
}

func (r *Repository) FinalizeVoice(
	ctx context.Context,
	userID, sessionID, accountID, visibility, status string,
	v *models.Voice,
) (newVoiceID, processedAudioKey, permanentKey string, err error) {

	processedAudioKey = fmt.Sprintf("voices/%s/%s-preview.wav", userID, sessionID)
	newVoiceID = cuid.New()
	permanentKey = fmt.Sprintf("/uploads/%s/voices/%s-audio.wav", userID, newVoiceID)

	err = r.DB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		// Insert new voice only if the session exists and belongs to user
		result := tx.Exec(`
            INSERT INTO voices(id, account_id, user_id, name, description,
                               visibility, status, source_sample)
            SELECT ?, ?, ?, ?, ?, ?, ?, ?
            FROM   voice_preview_sessions
            WHERE  id = ? AND user_id = ?
            FOR UPDATE OF voice_preview_sessions
            LIMIT  1`,
			newVoiceID, accountID, userID, v.Name, v.Description,
			visibility, status, permanentKey,
			sessionID, userID,
		)
		if result.Error != nil {
			return result.Error
		}
		if result.RowsAffected == 0 {
			return ErrSessionNotFound
		}

		// Insert tags into join table
		if len(v.VoiceTag) > 0 {
			for _, tag := range v.VoiceTag {
				// ensure tag exists (optional, depends on your model)
				if err := tx.Clauses(clause.OnConflict{DoNothing: true}).
					Create(&tag).Error; err != nil {
					return err
				}

				// insert into join table
				if err := tx.Exec(`
                INSERT INTO voice_voice_tags (voice_id, voice_tag_id)
                VALUES (?, ?) ON CONFLICT DO NOTHING`,
					newVoiceID, tag.ID,
				).Error; err != nil {
					return err
				}
			}
		}

		// Delete the session row once voice is finalized
		return tx.Exec("DELETE FROM voice_preview_sessions WHERE id = ?", sessionID).Error
	})

	return newVoiceID, processedAudioKey, permanentKey, err
}

func (r *Repository) GetUserVoiceListWithMeta(
	ctx context.Context,
	search string,
	page, limit int32,
	sortBy, sortOrder, userID string,
) (voices []models.Voice, meta PaginationMeta, err error) {
	return r.getUserVoiceListMeta(ctx, search, page, limit, sortBy, sortOrder, userID)
}

func (r *Repository) getUserVoiceListMeta(
	ctx context.Context,
	search string,
	page, limit int32,
	sortBy, sortOrder, userID string,
) (voices []models.Voice, meta PaginationMeta, err error) {

	/* ---------- guard-rails ---------- */
	if page < 1 {
		page = 1
	}
	if limit < 1 || limit > 50 {
		limit = 8
	}
	switch sortBy {
	case "name", "created_at", "updated_at":
	default:
		sortBy = "created_at"
	}
	if sortOrder != "asc" && sortOrder != "desc" {
		sortOrder = "desc"
	}
	offset := (page - 1) * limit

	/* ---------- single query ---------- */
	type row struct {
		models.Voice
		TotalItems int64 `gorm:"column:total_items"`
	}
	var rows []row

	stmt := r.DB.WithContext(ctx).
		Model(&models.Voice{}).
		Select("voices.*, count(*) over() as total_items").
		Where("user_id = ? AND status = ? AND visibility = ?", userID, "PUBLISHED", "PUBLIC").
		Preload("VoiceTag")

	if search = strings.TrimSpace(search); search != "" {
		stmt = stmt.Where("name ILIKE ?", "%"+search+"%")
	}

	err = stmt.
		Order(clause.OrderByColumn{Column: clause.Column{Name: sortBy}, Desc: sortOrder == "desc"}).
		Limit(int(limit)).
		Offset(int(offset)).
		Find(&rows).Error
	if err != nil {
		return nil, PaginationMeta{}, err
	}

	/* ---------- build returns ---------- */
	for _, r := range rows {
		voices = append(voices, r.Voice)
	}
	var total int64
	if len(rows) > 0 {
		total = rows[0].TotalItems
	}
	meta = PaginationMeta{
		Page:       page,
		Limit:      limit,
		TotalItems: total,
		TotalPages: int32((total + int64(limit) - 1) / int64(limit)),
		HasNext:    int64(offset)+int64(len(voices)) < total,
	}
	return voices, meta, nil
}

func (r *Repository) GetProfileVoiceListWithMeta(
	ctx context.Context,
	search string,
	page, limit int32,
	sortBy, sortOrder, userID string,
) (voices []models.Voice, meta PaginationMeta, err error) {
	return r.getProfileVoiceListMeta(ctx, search, page, limit, sortBy, sortOrder, userID)
}

// ---------- internal implementation ----------
func (r *Repository) getProfileVoiceListMeta(
	ctx context.Context,
	search string,
	page, limit int32,
	sortBy, sortOrder, userID string,
) (voices []models.Voice, meta PaginationMeta, err error) {

	/* ---------- guard-rails ---------- */
	if page < 1 {
		page = 1
	}
	if limit < 1 || limit > 50 {
		limit = 8
	}
	switch sortBy {
	case "name", "created_at", "updated_at":
	default:
		sortBy = "created_at"
	}
	if sortOrder != "asc" && sortOrder != "desc" {
		sortOrder = "desc"
	}
	offset := (page - 1) * limit

	/* ---------- single query ---------- */
	type row struct {
		models.Voice
		TotalItems int64 `gorm:"column:total_items"`
	}
	var rows []row

	stmt := r.DB.WithContext(ctx).
		Model(&models.Voice{}).
		Select("voices.*, count(*) over() as total_items").
		Where("user_id = ? AND status = ?", userID, "PUBLISHED").
		Preload("VoiceTag")

	if search = strings.TrimSpace(search); search != "" {
		stmt = stmt.Where("name ILIKE ?", "%"+search+"%")
	}

	err = stmt.
		Order(clause.OrderByColumn{Column: clause.Column{Name: sortBy}, Desc: sortOrder == "desc"}).
		Limit(int(limit)).
		Offset(int(offset)).
		Find(&rows).Error
	if err != nil {
		return nil, PaginationMeta{}, err
	}

	/* ---------- build returns ---------- */
	for _, r := range rows {
		voices = append(voices, r.Voice)
	}
	var total int64
	if len(rows) > 0 {
		total = rows[0].TotalItems
	}
	meta = PaginationMeta{
		Page:       page,
		Limit:      limit,
		TotalItems: total,
		TotalPages: int32((total + int64(limit) - 1) / int64(limit)),
		HasNext:    int64(offset)+int64(len(voices)) < total,
	}
	return voices, meta, nil
}

func (r *Repository) ReturnPopularTag(ctx context.Context) ([]models.VoiceTag, error) {
	var tags []models.VoiceTag

	// Try to get from Redis cache first
	err := r.Cache.GetJSON(ctx, popularTagsCacheKey, &tags)
	if err == nil {
		// Cache hit
		return tags, nil
	}

	// Cache miss - load from database
	err = r.DB.WithContext(ctx).
		Where("name IN ?", seedNames).
		Find(&tags).Error

	if err != nil {
		return nil, fmt.Errorf("failed to load popular tags from DB: %w", err)
	}

	// Update cache asynchronously to avoid blocking the response
	go func() {
		bgCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = r.Cache.SetJSON(bgCtx, popularTagsCacheKey, tags, popularTagsCacheTTL)
	}()

	return tags, nil
}

func (r *Repository) SearchTags(ctx context.Context, query string, limit int) ([]models.VoiceTag, error) {
	if limit <= 0 {
		limit = 20
	}
	if limit > 50 {
		limit = 50
	}

	var tags []models.VoiceTag
	err := r.DB.WithContext(ctx).
		Model(&models.VoiceTag{}).
		Where("name ILIKE ?", "%"+query+"%").
		Limit(limit).
		Find(&tags).Error

	if err != nil {
		return nil, err
	}

	return tags, nil
}

func normalisedName(n string) string {
	return strings.ToLower(strings.TrimSpace(n))
}

func (r *Repository) InsertTagRequestIfNotPending(
	ctx context.Context,
	rawName, userID string,
) (newID string, err error) {
	name := normalisedName(rawName)
	if name == "" {
		return "", status.Error(codes.InvalidArgument, "tag name cannot be empty")
	}

	newID = cuid.New()
	err = r.DB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		// 1. insert request (or do nothing if pending name already exists)
		tagReq := models.TagRequest{
			ID:   newID,
			Name: name,
			// status defaults to PENDING
		}
		if err := tx.Create(&tagReq).Error; err != nil {
			// unique violation on (name,PENDING) → duplicate
			if strings.Contains(err.Error(), "idx_tag_request_name_pending") ||
				strings.Contains(err.Error(), "duplicate key") {
				return status.Error(codes.AlreadyExists,
					fmt.Sprintf("tag request '%s' already pending", name))
			}
			return err
		}

		// 2. link user
		return tx.Create(&models.UserTagRequest{
			TagRequestID: newID,
			UserID:       userID,
		}).Error
	})
	return
}

func (r *Repository) AdminListTag(
	ctx context.Context,
	search string,
	page, limit int32,
	sortBy, sortOrder string,
) (tags []models.VoiceTag, meta PaginationMeta, err error) {

	/* ---------- guard-rails ---------- */
	if page < 1 {
		page = 1
	}
	if limit < 1 || limit > 50 {
		limit = 8
	}
	switch sortBy {
	case "name", "created_at", "updated_at":
	default:
		sortBy = "created_at"
	}
	if sortOrder != "asc" && sortOrder != "desc" {
		sortOrder = "desc"
	}
	offset := (page - 1) * limit

	/* ---------- single query ---------- */
	type row struct {
		models.VoiceTag
		UsageCount int64 `gorm:"column:usage_count"`
		TotalItems int64 `gorm:"column:total_items"`
	}
	var rows []row

	stmt := r.DB.WithContext(ctx).
		Model(&models.VoiceTag{}).
		Select(`voice_tags.*,
	        COALESCE(cnt.usage, 0) AS usage_count,
	        COUNT(*) OVER() AS total_items`).
		Joins(`LEFT JOIN (
	          SELECT voice_tag_id, COUNT(*) AS usage
	          FROM voice_voice_tags
	          GROUP BY voice_tag_id
	        ) cnt ON cnt.voice_tag_id = voice_tags.id`)

	if search = strings.TrimSpace(search); search != "" {
		stmt = stmt.Where("voice_tags.name ILIKE ?", "%"+search+"%")
	}

	err = stmt.
		Order(clause.OrderByColumn{Column: clause.Column{Name: sortBy}, Desc: sortOrder == "desc"}).
		Limit(int(limit)).
		Offset(int(offset)).
		Find(&rows).Error
	if err != nil {
		return nil, PaginationMeta{}, err
	}

	/* ---------- build returns ---------- */
	for _, r := range rows {
		t := r.VoiceTag
		// map computed usage_count into Tag if you want to expose it
		// or extend your models.Tag with a `UsageCount int64 `gorm:"-"`` field
		// Example:
		// t.UsageCount = r.UsageCount
		tags = append(tags, t)
	}

	var total int64
	if len(rows) > 0 {
		total = rows[0].TotalItems
	}
	meta = PaginationMeta{
		Page:       page,
		Limit:      limit,
		TotalItems: total,
		TotalPages: int32((total + int64(limit) - 1) / int64(limit)),
		HasNext:    int64(offset)+int64(len(tags)) < total,
	}
	return tags, meta, nil
}

func (r *Repository) AdminListRequestTag(
	ctx context.Context,
	search string,
	page, limit int32,
	sortBy, sortOrder string,
) (reqs []models.TagRequest, meta PaginationMeta, err error) {

	/* ---------- guard-rails ---------- */
	if page < 1 {
		page = 1
	}
	if limit < 1 || limit > 50 {
		limit = 8
	}
	switch sortBy {
	case "name", "created_at", "updated_at":
	default:
		sortBy = "created_at"
	}
	if sortOrder != "asc" && sortOrder != "desc" {
		sortOrder = "desc"
	}
	offset := (page - 1) * limit

	/* ---------- single query ---------- */
	type row struct {
		models.TagRequest
		RequestCount  int64     `gorm:"column:request_count"`
		LastRequestAt time.Time `gorm:"column:last_request_at"`
		TotalItems    int64     `gorm:"column:total_items"`
	}

	var rows []row

	stmt := r.DB.WithContext(ctx).
		Model(&models.TagRequest{}).
		Select(`
			voice_tag_requests.*,
			COALESCE(req.cnt,0) AS request_count,
			req.last_req AS last_request_at,
			COUNT(*) OVER() AS total_items
		`).
		Joins(`LEFT JOIN (
			SELECT tag_request_id,
			       COUNT(*) AS cnt,
			       MAX(requested_at) AS last_req
			FROM user_voice_tag_requests
			GROUP BY tag_request_id
		) req ON req.tag_request_id = voice_tag_requests.id`)

	if search = strings.TrimSpace(search); search != "" {
		stmt = stmt.Where("voice_tag_requests.name ILIKE ?", "%"+search+"%")
	}

	err = stmt.
		Order(clause.OrderByColumn{
			Column: clause.Column{Name: sortBy}, Desc: sortOrder == "desc"}).
		Limit(int(limit)).
		Offset(int(offset)).
		Find(&rows).Error
	if err != nil {
		return nil, PaginationMeta{}, err
	}

	/* ---------- build returns ---------- */
	for _, r := range rows {
		reqs = append(reqs, r.TagRequest)
		// optionally map RequestCount / LastRequestAt to TagRequest struct
	}

	var total int64
	if len(rows) > 0 {
		total = rows[0].TotalItems
	}
	meta = PaginationMeta{
		Page:       page,
		Limit:      limit,
		TotalItems: total,
		TotalPages: int32((total + int64(limit) - 1) / int64(limit)),
		HasNext:    int64(offset)+int64(len(reqs)) < total,
	}

	return reqs, meta, nil
}

// Repository layer
func (r *Repository) InsertTagAsAdmin(ctx context.Context, raw string) (id string, err error) {
	name := normalisedName(raw)
	if name == "" {
		return "", status.Error(codes.InvalidArgument, "tag name cannot be empty")
	}

	// one round-trip, no exception handling
	res := r.DB.WithContext(ctx).
		Clauses(clause.OnConflict{DoNothing: true}).
		Create(&models.VoiceTag{Name: name})

	if res.Error != nil {
		return "", res.Error // real I/O error
	}
	if res.RowsAffected == 0 {
		return "", status.Errorf(codes.AlreadyExists, "tag '%s' already exists", name)
	}
	return name, nil // or return the auto-generated UUID if you use one
}

func (r *Repository) RenameTag(ctx context.Context, id, newName string) (string, error) {
	newName = normalisedName(newName) // keep capitalisation consistent

	var tag models.VoiceTag
	if err := r.DB.WithContext(ctx).
		Where("id = ?", id).
		First(&tag).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return "", status.Error(codes.NotFound, "tag not found")
		}
		return "", err // real I/O error
	}

	// nothing to do?
	if strings.EqualFold(tag.Name, newName) {
		return tag.Name, status.Error(codes.AlreadyExists, "no change applied")
	}

	// actual rename
	if err := r.DB.WithContext(ctx).
		Model(&tag).
		Update("name", newName).Error; err != nil {
		return "", err
	}
	return newName, nil
}

func (r *Repository) DeleteTag(ctx context.Context, id string) error {
	// GORM’s Delete needs a model with primary-key set
	result := r.DB.WithContext(ctx).
		Delete(&models.VoiceTag{}, "id = ?", id)

	if result.Error != nil { // real I/O error
		return result.Error
	}
	if result.RowsAffected == 0 { // nothing deleted
		return status.Error(codes.NotFound, "tag not found")
	}
	return nil
}

func (r *Repository) DeleteTagsBulk(ctx context.Context, ids []string) (int64, error) {
	if len(ids) == 0 {
		return 0, nil
	}

	tx := r.DB.WithContext(ctx).Where("id IN ?", ids).Delete(&models.VoiceTag{})
	return tx.RowsAffected, tx.Error
}
