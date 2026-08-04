package op

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/bestruirui/octopus/internal/db"
	"github.com/bestruirui/octopus/internal/model"
	"gorm.io/gorm"
)

// ChannelHealth — mod3 health state machine op layer.
// Sidecar table keyed by channel_id. Lazy init: row created on first probe.
//
// State transitions (see ChannelHealthUpdate for full rules):
//   ok (2xx/3xx)     → state=healthy,    next_probe_at=now+6h,  reset all counters
//   throttled (429)  → consecutive_429++
//        <5           → next_probe_at=now+2h
//        >=5          → state=throttled,  next_probe_at=now+6h (freeze window)
//   auth (401/403)   → consecutive_401++
//        <5           → next_probe_at=now+6h
//        >=5          → state=frozen, channel auto-disabled, no further probes
//   upstream (5xx/timeout) → consecutive_5xx++
//        <2           → next_probe_at=now+6h
//        >=2          → state=degraded, next_probe_at=now+24h

// probe intervals
const (
	probeIntervalBase       = 6 * time.Hour
	probeIntervalDegraded   = 24 * time.Hour
	probeIntervalThrottled  = 6 * time.Hour
	probeIntervalAuth       = 6 * time.Hour
	probeIntervalFrozen     = 24 * time.Hour // sanity backstop; frozen shouldn't probe at all

	threshold429Freeze  = 5
	threshold401Freeze  = 5
	threshold5xxDegrade = 2
)

// ChannelHealthProbeResult — input to ChannelHealthUpdate
type ChannelHealthProbeResult struct {
	StatusCode int
	LatencyMs  int
	Class      model.ChannelHealthProbeClass
	Err        error
}

// ChannelHealthGet — fetch health row (nil, nil) if not yet created
func ChannelHealthGet(ctx context.Context, channelID int) (*model.ChannelHealth, error) {
	if channelID == 0 {
		return nil, errors.New("channel_id is required")
	}
	var h model.ChannelHealth
	err := db.GetDB().WithContext(ctx).Where("channel_id = ?", channelID).First(&h).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &h, nil
}

// ChannelHealthList — list all health rows (for diagnostics)
func ChannelHealthList(ctx context.Context) ([]model.ChannelHealth, error) {
	var out []model.ChannelHealth
	if err := db.GetDB().WithContext(ctx).Find(&out).Error; err != nil {
		return nil, err
	}
	return out, nil
}

// ChannelHealthUpdate — apply probe result, transition state, write next_probe_at.
// Returns the updated row, and a bool `autoDisabled` indicating whether
// the channel was just auto-disabled (frozen path). Caller should also
// persist channel.Enabled=false; this function only flips the health row.
func ChannelHealthUpdate(ctx context.Context, channelID int, r ChannelHealthProbeResult) (*model.ChannelHealth, bool, error) {
	if channelID == 0 {
		return nil, false, errors.New("channel_id is required")
	}

	now := time.Now()

	tx := db.GetDB().WithContext(ctx).Begin()
	if tx.Error != nil {
		return nil, false, tx.Error
	}
	defer func() {
		if r := recover(); r != nil {
			tx.Rollback()
		}
	}()

	// Load existing row inside transaction (lock for update to serialize concurrent probes)
	var h model.ChannelHealth
	err := tx.Set("gorm:query_option", "FOR UPDATE").Where("channel_id = ?", channelID).First(&h).Error
	created := false
	if errors.Is(err, gorm.ErrRecordNotFound) {
		h = model.ChannelHealth{ChannelID: channelID}
		created = true
		err = nil
	}
	if err != nil {
		tx.Rollback()
		return nil, false, err
	}

	// Update probe record fields
	h.LastProbeAt = now
	h.LastProbeClass = r.Class
	h.LastProbeStatus = r.StatusCode
	h.LastProbeLatency = r.LatencyMs
	if r.Err != nil {
		h.LastError = r.Err.Error()
	} else {
		h.LastError = ""
	}
	h.UpdatedAt = now

	autoDisabled := false

	switch r.Class {
	case model.ChannelHealthProbeClassOK:
		// 2xx/3xx — fully healthy, reset all counters
		h.State = model.ChannelHealthStateHealthy
		h.Consecutive2xx++
		h.Consecutive5xx = 0
		h.Consecutive429 = 0
		h.Consecutive401 = 0
		h.NextProbeAt = now.Add(probeIntervalBase)

	case model.ChannelHealthProbeClassThrottled:
		h.Consecutive429++
		h.Consecutive2xx = 0
		if h.Consecutive429 >= threshold429Freeze {
			h.State = model.ChannelHealthStateThrottled
			h.NextProbeAt = now.Add(probeIntervalThrottled)
		} else {
			h.State = model.ChannelHealthStateDegraded
			h.NextProbeAt = now.Add(2 * time.Hour)
		}

	case model.ChannelHealthProbeClassAuth:
		h.Consecutive401++
		h.Consecutive2xx = 0
		if h.Consecutive401 >= threshold401Freeze {
			h.State = model.ChannelHealthStateFrozen
			h.NextProbeAt = now.Add(probeIntervalFrozen)
			autoDisabled = true
		} else {
			h.State = model.ChannelHealthStateDegraded
			h.NextProbeAt = now.Add(probeIntervalAuth)
		}

	case model.ChannelHealthProbeClassUpstream:
		h.Consecutive5xx++
		h.Consecutive2xx = 0
		if h.Consecutive5xx >= threshold5xxDegrade {
			h.State = model.ChannelHealthStateDegraded
			h.NextProbeAt = now.Add(probeIntervalDegraded)
		} else {
			// single 5xx: stay at previous state if any, else degraded
			if h.State == "" {
				h.State = model.ChannelHealthStateHealthy
			}
			h.NextProbeAt = now.Add(probeIntervalBase)
		}

	default:
		// other 4xx: treat as soft failure, don't bump 5xx/429/401 counters
		if h.State == "" {
			h.State = model.ChannelHealthStateHealthy
		}
		h.NextProbeAt = now.Add(probeIntervalBase)
	}

	// Persist
	if created {
		if err := tx.Create(&h).Error; err != nil {
			tx.Rollback()
			return nil, false, err
		}
	} else {
		if err := tx.Save(&h).Error; err != nil {
			tx.Rollback()
			return nil, false, err
		}
	}

	if err := tx.Commit().Error; err != nil {
		return nil, false, err
	}

	return &h, autoDisabled, nil
}

// ChannelHealthClear — delete a health row (e.g. when channel is deleted)
func ChannelHealthClear(ctx context.Context, channelID int) error {
	return db.GetDB().WithContext(ctx).Where("channel_id = ?", channelID).Delete(&model.ChannelHealth{}).Error
}

// ChannelHealthShouldProbe — returns true if the next_probe_at is in the past (or no row).
// frozen state is treated as "do not probe" regardless of next_probe_at.
func ChannelHealthShouldProbe(h *model.ChannelHealth) bool {
	if h == nil {
		return true
	}
	if h.State == model.ChannelHealthStateFrozen {
		return false
	}
	return !time.Now().Before(h.NextProbeAt)
}

// String helper for logs
func ChannelHealthString(h *model.ChannelHealth) string {
	if h == nil {
		return "no-health-row"
	}
	return fmt.Sprintf("state=%s last_class=%s last_status=%d consecutive(2xx=%d 5xx=%d 429=%d 401=%d) next_probe_in=%s",
		h.State, h.LastProbeClass, h.LastProbeStatus,
		h.Consecutive2xx, h.Consecutive5xx, h.Consecutive429, h.Consecutive401,
		time.Until(h.NextProbeAt).Truncate(time.Second))
}
