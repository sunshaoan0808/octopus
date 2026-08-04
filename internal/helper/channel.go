package helper

import (
	"context"
	"errors"
	"fmt"
	"net/http"

	"github.com/bestruirui/octopus/internal/client"
	"github.com/bestruirui/octopus/internal/model"
	"github.com/bestruirui/octopus/internal/op"
	"github.com/bestruirui/octopus/internal/utils/log"
)

var _ = errors.New
var _ = fmt.Errorf

func ChannelHttpClient(channel *model.Channel) (*http.Client, error) {
	return ChannelHTTPClientWithContext(context.Background(), channel)
}

func ChannelHTTPClientWithContext(ctx context.Context, channel *model.Channel) (*http.Client, error) {
	if channel == nil {
		return nil, errors.New("channel is nil")
	}
	switch channel.ProxyMode {
	case "", model.ProxyUsageModeDirect:
		return client.GetHTTPClientSystemProxy(false)
	case model.ProxyUsageModeSystem:
		return client.GetHTTPClientSystemProxy(true)
	case model.ProxyUsageModePool:
		if channel.ProxyConfigID == nil || *channel.ProxyConfigID <= 0 {
			return nil, fmt.Errorf("proxy config id is required when proxy mode is pool")
		}
		proxyURL, err := op.ProxyURLForConfig(*channel.ProxyConfigID, ctx)
		if err != nil {
			return nil, err
		}
		return client.GetHTTPClientCustomProxy(proxyURL)
	default:
		return nil, fmt.Errorf("unsupported proxy mode: %s", channel.ProxyMode)
	}
}

func ChannelBaseUrlDelayUpdate(channel *model.Channel, ctx context.Context) {
	if channel == nil {
		return
	}
	newBaseUrls := make([]model.BaseUrl, 0, len(channel.BaseUrls))
	for _, baseUrl := range channel.BaseUrls {
		if baseUrl.URL == "" {
			continue
		}
		httpClient, err := ChannelHTTPClientWithContext(ctx, channel)
		if err != nil {
			log.Warnf("failed to get http client (channel=%d): %v", channel.ID, err)
			continue
		}
		// mod3: use the probe variant so we can classify the response.
		probe := GetUrlProbe(httpClient, baseUrl.URL, ctx)
		class := ClassifyProbeStatus(probe.HTTPStatus)
		if probe.Err != nil {
			log.Warnf("channel=%d base_url=%s probe err: %v", channel.ID, baseUrl.URL, probe.Err)
		}
		// Only write the delay if the response wasn't a hard auth failure —
		// a 401 base_url is misconfigured; recording it as a fast "0ms ok"
		// would mask the problem. Treat 4xx-other / 5xx / timeout as
		// having a usable delay (server responded, just not happily).
		if class != "auth" {
			newBaseUrls = append(newBaseUrls, model.BaseUrl{
				URL:   baseUrl.URL,
				Delay: probe.LatencyMs,
			})
		}
		// mod3: feed the channel health state machine with the worst class
		// across all base_urls. Multiple base_urls → take the worst one
		// (auth > throttled > upstream > other > ok).
		worst := worstClass("", class)
		if _, autoDisabled, herr := op.ChannelHealthUpdate(ctx, channel.ID, op.ChannelHealthProbeResult{
			StatusCode: probe.HTTPStatus,
			LatencyMs:  probe.LatencyMs,
			Class:      model.ChannelHealthProbeClass(worst),
		}); herr != nil {
			log.Warnf("channel=%d health update failed: %v", channel.ID, herr)
		} else if autoDisabled {
			// 5-streak auth: flip channel.Enabled=false (immediate cutoff).
			if err := op.ChannelEnabledManaged(channel.ID, false, ctx); err != nil {
				log.Warnf("channel=%d auto-disable failed: %v", channel.ID, err)
			} else {
				log.Warnf("channel=%d (%s) auto-disabled: 5 consecutive 401/403 on base_url probes",
					channel.ID, channel.Name)
			}
		}
	}
	if len(newBaseUrls) > 0 {
		op.ChannelBaseUrlUpdate(channel.ID, newBaseUrls)
	}
}

// worstClass — keep the more severe of two classes.
// severity: auth > throttled > upstream > other > ok
func worstClass(cur, next string) string {
	sev := func(c string) int {
		switch c {
		case "auth":
			return 4
		case "throttled":
			return 3
		case "upstream":
			return 2
		case "other":
			return 1
		default:
			return 0
		}
	}
	if sev(next) > sev(cur) {
		return next
	}
	return cur
}

func ChannelAutoGroup(channel *model.Channel, ctx context.Context) {
	op.ChannelAutoGroup(channel, ctx)
}
