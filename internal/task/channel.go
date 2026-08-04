package task

import (
	"context"
	"time"

	"github.com/bestruirui/octopus/internal/helper"
	"github.com/bestruirui/octopus/internal/op"
	"github.com/bestruirui/octopus/internal/utils/log"
)

// mod3: base_url probe task reads the per-channel health state machine
// to decide whether to probe. frozen channels are skipped entirely.
// channels whose NextProbeAt is in the future are skipped.
// throttled/degraded channels are still probed (so the upstream can
// recover), but at the cadence the state machine asks for.
func ChannelBaseUrlDelayTask() {
	log.Debugf("channel base url delay task started")
	startTime := time.Now()
	defer func() {
		log.Debugf("channel base url delay task finished, update time: %s", time.Since(startTime))
	}()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Minute)
	defer cancel()
	channels, err := op.ChannelList(ctx)
	if err != nil {
		log.Errorf("failed to list channels: %v", err)
		return
	}
	probed, skipped := 0, 0
	for _, channel := range channels {
		h, herr := op.ChannelHealthGet(ctx, channel.ID)
		if herr != nil {
			log.Warnf("channel=%d health get failed: %v (probing anyway)", channel.ID, herr)
		}
		if !op.ChannelHealthShouldProbe(h) {
			skipped++
			continue
		}
		helper.ChannelBaseUrlDelayUpdate(&channel, ctx)
		probed++
	}
	log.Infof("channel base url delay task done: probed=%d skipped=%d total=%d",
		probed, skipped, len(channels))
}
