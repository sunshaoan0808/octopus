package model

import "time"

// ChannelHealthState — channel probe health state
// healthy   — last probe returned 2xx/3xx
// degraded  — last probe returned 5xx or timed out (>=2 consecutive)
// throttled — last probe returned 429 (>=5 consecutive, freeze window)
// frozen    — last probe returned 401/403 (>=5 consecutive, channel auto-disabled)
type ChannelHealthState string

const (
	ChannelHealthStateHealthy   ChannelHealthState = "healthy"
	ChannelHealthStateDegraded  ChannelHealthState = "degraded"
	ChannelHealthStateThrottled ChannelHealthState = "throttled"
	ChannelHealthStateFrozen    ChannelHealthState = "frozen"
)

// ChannelHealthProbeClass — coarse classification of probe response
type ChannelHealthProbeClass string

const (
	ChannelHealthProbeClassOK        ChannelHealthProbeClass = "ok"        // 2xx/3xx
	ChannelHealthProbeClassThrottled ChannelHealthProbeClass = "throttled" // 429
	ChannelHealthProbeClassAuth      ChannelHealthProbeClass = "auth"      // 401/403
	ChannelHealthProbeClassUpstream  ChannelHealthProbeClass = "upstream"  // 5xx / timeout
	ChannelHealthProbeClassOther     ChannelHealthProbeClass = "other"     // other 4xx
)

// ChannelHealth — per-channel probe state. One row per channel, sidecar table.
// Created lazily on first probe (no pre-population). Lazy init avoids
// noisy migration on existing large deployments.
type ChannelHealth struct {
	ChannelID        int                      `gorm:"primaryKey;column:channel_id" json:"channel_id"`
	State            ChannelHealthState        `gorm:"column:state;index" json:"state"`
	NextProbeAt      time.Time                 `gorm:"column:next_probe_at;index" json:"next_probe_at"`
	LastProbeAt      time.Time                 `gorm:"column:last_probe_at" json:"last_probe_at"`
	LastProbeClass   ChannelHealthProbeClass   `gorm:"column:last_probe_class" json:"last_probe_class"`
	LastProbeStatus  int                       `gorm:"column:last_probe_status" json:"last_probe_status"`
	LastProbeLatency int                       `gorm:"column:last_probe_latency_ms" json:"last_probe_latency_ms"`
	LastError        string                    `gorm:"column:last_error" json:"last_error"`

	Consecutive2xx   int `gorm:"column:consecutive_2xx" json:"consecutive_2xx"`
	Consecutive5xx   int `gorm:"column:consecutive_5xx" json:"consecutive_5xx"`
	Consecutive429   int `gorm:"column:consecutive_429" json:"consecutive_429"`
	Consecutive401   int `gorm:"column:consecutive_401" json:"consecutive_401"`

	UpdatedAt time.Time `gorm:"column:updated_at" json:"updated_at"`
}

func (ChannelHealth) TableName() string { return "channel_health" }
