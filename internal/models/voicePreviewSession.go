// file: backend/voice/internal/models/voicePreviewSession.go
package models

import (
	"time"
	"github.com/lucsky/cuid"
	"gorm.io/gorm"
)

type VoicePreviewSession struct{
	ID          	string    	`gorm:"primaryKey;column:id"`
	UserId		string		`gorm:"column:user_id"`

	TempKey			string 		`gorm:"column:temp_key"`

	CreatedAt   	time.Time      `gorm:"column:created_at"`
    ExpiredAt   	time.Time     `gorm:"column:expired_at"`
}

func (VoicePreviewSession) TableName() string {
	return "voice_preview_sessions"
}

func (t *VoicePreviewSession) BeforeCreate(tx *gorm.DB) (err error) {
	if t.ID == "" {
		t.ID = cuid.New()
	}
	return
}
