package helper

import (
	"context"
	"net/http"
	"time"
)

// UrlProbeResult — mod3: extends GetUrlDelay to also return the HTTP status
// (or 0 on transport error) so callers can classify the response into
// the channel health state machine's probe classes.
type UrlProbeResult struct {
	LatencyMs int
	HTTPStatus int
	Err        error
}

// ClassifyProbeStatus — mod3: map an HTTP status code to the channel
// health probe class. Centralized so the helper, outlier recovery, and
// the manual /test endpoint all agree on classification rules.
func ClassifyProbeStatus(status int) string {
	switch {
	case status == 0:
		return "upstream" // network error / timeout
	case status == 429:
		return "throttled"
	case status == 401 || status == 403:
		return "auth"
	case status >= 500:
		return "upstream"
	case status >= 200 && status < 400:
		return "ok"
	default:
		return "other" // 4xx other than 401/403/429
	}
}

// GetUrlDelay — original behavior preserved: returns latency (ms).
// For mod3, use GetUrlProbe instead — it returns status code too.
func GetUrlDelay(httpClient *http.Client, url string, ctx context.Context) (int, error) {
	r := GetUrlProbe(httpClient, url, ctx)
	return r.LatencyMs, r.Err
}

// GetUrlProbe — mod3: HEAD probe that returns latency + status.
// Closes the body, never panics on transport errors (returns Err).
func GetUrlProbe(httpClient *http.Client, url string, ctx context.Context) UrlProbeResult {
	start := time.Now()
	req, _ := http.NewRequestWithContext(ctx, http.MethodHead, url, nil)
	// 防止 Go 默认 User-Agent 泄露到上游
	req.Header.Set("User-Agent", "")
	resp, err := httpClient.Do(req)
	latency := int(time.Since(start).Milliseconds())
	if err != nil {
		return UrlProbeResult{LatencyMs: latency, HTTPStatus: 0, Err: err}
	}
	if resp != nil {
		resp.Body.Close()
		return UrlProbeResult{LatencyMs: latency, HTTPStatus: resp.StatusCode, Err: nil}
	}
	return UrlProbeResult{LatencyMs: latency, HTTPStatus: 0, Err: nil}
}
