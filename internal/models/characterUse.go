// file: backend/voice/internal/models/characterUse.go
package models

type CharacterUse struct{
	CharacterId	string	`gorm:"column:character_id"`
	VoiceID		string	`gorm:"voice_id"`
}

func (CharacterUse) TableName() string {
	return "character_uses"
}