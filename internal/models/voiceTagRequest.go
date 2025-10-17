package models
import (
	"time"
	"github.com/lucsky/cuid"
	"gorm.io/gorm"
)

type TagRequestStatus string

const (
    TagRequestPending  TagRequestStatus = "PENDING"
    TagRequestApproved TagRequestStatus = "APPROVED"
    TagRequestRejected TagRequestStatus = "REJECTED"
)

type TagRequest struct {
    ID        		string            	`gorm:"primaryKey;column:id"`
    Name      		string            	`gorm:"unique;column:name"`
    CreatedAt 		time.Time         	`gorm:"column:created_at"`
    Status    		TagRequestStatus	`gorm:"type:varchar(20);default:'PENDING';column:status"`
    RequestCount    int                 
    UserTagRequests []UserTagRequest 	`gorm:"foreignKey:TagRequestID"`
    LastRequestAt   *time.Time          
}

func (TagRequest) TableName() string {
    return "voice_tag_requests"
}

func (t *TagRequest) BeforeCreate(tx *gorm.DB) (err error) {
	if t.ID == "" {
		t.ID = cuid.New()
	}
	return
}