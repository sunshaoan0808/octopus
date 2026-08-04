package migrate

import (
	"github.com/bestruirui/octopus/internal/model"
	"gorm.io/gorm"
)

func init() {
	RegisterAfterAutoMigration(Migration{
		Version: 18,
		Up:      migrateChannelHealth,
	})
}

// migrateChannelHealth — mod3: create channel_health sidecar table.
// Lazy-populated on first probe (no pre-population here), so this is a
// cheap, idempotent CREATE TABLE IF NOT EXISTS via gorm AutoMigrate.
func migrateChannelHealth(db *gorm.DB) error {
	if db == nil {
		return nil
	}
	return db.AutoMigrate(&model.ChannelHealth{})
}
