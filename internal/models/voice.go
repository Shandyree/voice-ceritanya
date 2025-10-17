// file: backend/voice/internal/models/voice.go
package models

import (
	"time"
	"github.com/lucsky/cuid"
	"gorm.io/gorm"
)

type Voice struct {
	ID          string `gorm:"primaryKey;column:id"`
	AccountId   string `gorm:"column:account_id"`
	UserId      string `gorm:"column:user_id"`
	Name        string `gorm:"column:name"`
	Description string `gorm:"column:description"`

	SourceSample string `gorm:"column:source_sample"`
	ClonedVoice  string `gorm:"column:cloned_voice"`
	Status       string `gorm:"type:voice_status;default:'PENDING'"`
	Visibility   string `gorm:"type:voice_visibility;default:'PRIVATE'"`

	CreatedAt time.Time  `gorm:"column:created_at"`
	UpdatedAt time.Time  `gorm:"column:updated_at"`
	DeletedAt *time.Time `gorm:"column:deleted_at"`

	CharacterUse []CharacterUse `gorm:"foreignKey:voice_id"`
	VoiceTag     []VoiceTag     `gorm:"many2many:voice_voice_tags;"`
}

func (Voice) TableName() string {
	return "voices"
}

func (t *Voice) BeforeCreate(tx *gorm.DB) (err error) {
	if t.ID == "" {
		t.ID = cuid.New()
	}
	return
}