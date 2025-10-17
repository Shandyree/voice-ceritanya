// file: backend/voice/internal/models/voiceTag.go
package models

import (
	"github.com/lucsky/cuid"
	"gorm.io/gorm"
	"time"
)

type VoiceTag struct {
	ID         string `gorm:"primaryKey;column:id"`
	Name       string `gorm:"unique;column:name"`
	UsageCount int    `gorm:"-"`

	Voice []Voice `gorm:"many2many:voice_voice_tags;"`

	CreatedAt time.Time      `gorm:"column:created_at;autoCreateTime"`
	UpdateAt  time.Time      `gorm:"column:updated_at"`
	DeletedAt gorm.DeletedAt `gorm:"index;column:deleted_at"`
}

func (VoiceTag) TableName() string {
	return "voice_tags"
}

func (t *VoiceTag) BeforeCreate(tx *gorm.DB) (err error) {
	if t.ID == "" {
		t.ID = cuid.New()
	}
	return
}
