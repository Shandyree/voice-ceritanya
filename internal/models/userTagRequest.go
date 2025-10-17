package models

import (
	"time"
)

type UserTagRequest struct {
    UserID      	string    	`gorm:"column:user_id"` // comes from User service
    TagRequestID 	string   	`gorm:"column:tag_request_id"`
    RequestedAt 	time.Time	`gorm:"column:requested_at;default:CURRENT_TIMESTAMP"`
    Request 		TagRequest 	`gorm:"foreignKey:TagRequestID;references:ID;constraint:OnDelete:CASCADE"`
}

func (UserTagRequest) TableName() string {
    return "user_voice_tag_requests"
}