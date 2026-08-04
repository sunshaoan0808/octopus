package handlers

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"fmt"
	"strings"
	"time"

	"github.com/bestruirui/octopus/internal/helper"
	"github.com/bestruirui/octopus/internal/model"
	"github.com/bestruirui/octopus/internal/op"
	"github.com/bestruirui/octopus/internal/server/middleware"
	"github.com/bestruirui/octopus/internal/server/resp"
	"github.com/bestruirui/octopus/internal/server/router"
	"github.com/gin-gonic/gin"
)

func init() {
	// mod3: manual channel test endpoint.
	// Uses the existing /api/v1/channel group; route /test is dedicated.
	fmt.Println("mod3 channel /test route registering")
	router.NewGroupRouter("/api/v1/channel").
		Use(middleware.Auth()).
		Use(middleware.RequireJSON()).
		AddRoute(router.NewRoute("/test", http.MethodPost).Handle(channelTest))
}

// helperChannelHTTPClient — wrap helper.ChannelHTTPClientWithContext.
// Re-imported here so channel_test.go has a stable entry point.
func helperChannelHTTPClient(ctx context.Context, ch *model.Channel) (*http.Client, error) {
	if ch == nil {
		return nil, errors.New("channel is nil")
	}
	return helper.ChannelHTTPClientWithContext(ctx, ch)
}

// classifyForTest — re-export of helper.ClassifyProbeStatus for the
// /test response. Keeps the rules in one place.
func classifyForTest(status int) string {
	switch {
	case status == 0:
		return "upstream"
	case status == 429:
		return "throttled"
	case status == 401 || status == 403:
		return "auth"
	case status >= 500:
		return "upstream"
	case status >= 200 && status < 400:
		return "ok"
	default:
		return "other"
	}
}

// ChannelTestRequest — manual /test payload.
//   channel_id : required
//   model      : optional; defaults to channel.Model (first one)
//   prompt     : optional; defaults to "ping" (NOT persisted in logs/DB)
type ChannelTestRequest struct {
	ChannelID int    `json:"channel_id" binding:"required"`
	Model     string `json:"model,omitempty"`
	Prompt    string `json:"prompt,omitempty"`
}

// ChannelTestResponse — mod3: manual test result. NEVER includes the
// response body in full; only the first 200 chars as an excerpt for
// debugging classification. NEVER logs the prompt.
type ChannelTestResponse struct {
	Status        string `json:"status"`         // ok|auth|throttled|upstream|other
	LatencyMs     int    `json:"latency_ms"`
	UpstreamStatus int   `json:"upstream_status"`
	ResponseExcerpt string `json:"response_excerpt,omitempty"` // first 200 chars
	Error         string `json:"error,omitempty"`
	AutoDisabled  bool   `json:"auto_disabled,omitempty"` // true if this call tripped the 5-streak auth threshold
}

func channelTest(c *gin.Context) {
	var req ChannelTestRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		resp.InvalidJSON(c)
		return
	}
	if req.ChannelID == 0 {
		resp.InvalidParam(c)
		return
	}
	if req.Prompt == "" {
		req.Prompt = "ping"
	}

	ctx, cancel := context.WithTimeout(c.Request.Context(), 60*time.Second)
	defer cancel()

	ch, err := op.ChannelGet(req.ChannelID, ctx)
	if err != nil || ch == nil {
		resp.Error(c, http.StatusNotFound, "channel not found")
		return
	}
	if len(ch.BaseUrls) == 0 || ch.BaseUrls[0].URL == "" {
		resp.Error(c, http.StatusBadRequest, "channel has no base_url")
		return
	}
	var key string
	if len(ch.Keys) > 0 {
		key = ch.Keys[0].ChannelKey
	}
	if key == "" {
		resp.Error(c, http.StatusBadRequest, "channel has no key")
		return
	}

	// Pick a model: explicit > channel model.
	modelName := req.Model
	if modelName == "" {
		// channel.Model is a comma-separated string; use first.
		if ch.Model != "" {
			for _, p := range strings.Split(ch.Model, ",") {
				p = strings.TrimSpace(p)
				if p != "" {
					modelName = p
					break
				}
			}
		}
	}
	if modelName == "" {
		resp.Error(c, http.StatusBadRequest, "no model resolvable; specify model in request")
		return
	}

	httpClient, err := helperChannelHTTPClient(ctx, ch)
	_ = err
	if err != nil {
		resp.Error(c, http.StatusInternalServerError, "http client build failed: "+err.Error())
		return
	}
	// Build a minimal chat completion request body.
	body := map[string]any{
		"model": modelName,
		"messages": []map[string]any{
			{"role": "user", "content": req.Prompt},
		},
		"max_tokens": 1, // keep cost/latency tiny
		"stream":     false,
	}
	bodyBytes, _ := json.Marshal(body)

	// Decide URL: openai-compatible /v1/chat/completions (default).
	// For Gemini / Anthropic, the path differs; we deliberately only
	// support OpenAI-compatible here (covers ~all LLM gateways).
	var baseURL string
	if len(ch.BaseUrls) > 0 {
		baseURL = ch.BaseUrls[0].URL
	}
	if baseURL == "" {
		resp.Error(c, http.StatusBadRequest, "channel has no base_url")
		return
	}
	fullURL := strings.TrimRight(baseURL, "/") + "/chat/completions"

	httpReq, _ := http.NewRequestWithContext(ctx, http.MethodPost, fullURL, bytes.NewReader(bodyBytes))
	// mod3: inline header setup (applyDefaultModelRequestHeaders is unexported).
	// Matches what /v1/models does, so /test gives an apples-to-apples signal.
	if httpReq.Header.Get("User-Agent") == "" {
		httpReq.Header.Set("User-Agent", "octopus-test/1.0")
	}
	if httpReq.Header.Get("Accept") == "" {
		httpReq.Header.Set("Accept", "application/json, text/plain, */*")
	}
	for _, h := range ch.CustomHeader {
		if h.HeaderKey != "" {
			httpReq.Header.Set(h.HeaderKey, h.HeaderValue)
		}
	}
	httpReq.Header.Set("Authorization", "Bearer "+key)
	httpReq.Header.Set("Content-Type", "application/json")

	start := time.Now()
	httpResp, doErr := httpClient.Do(httpReq)
	latency := int(time.Since(start).Milliseconds())

	result := ChannelTestResponse{
		LatencyMs:      latency,
		UpstreamStatus: 0,
	}

	if doErr != nil {
		// network/timeout error → upstream class
		result.Status = "upstream"
		result.Error = doErr.Error()
	} else {
		defer httpResp.Body.Close()
		result.UpstreamStatus = httpResp.StatusCode
		// Read first 200 bytes for the response excerpt; mod3 deliberately
		// does NOT persist full body (avoid storing sensitive upstream data).
		bodyBuf := make([]byte, 200)
		n, _ := io.ReadFull(httpResp.Body, bodyBuf)
		result.ResponseExcerpt = string(bodyBuf[:n])
		result.Status = classifyForTest(httpResp.StatusCode)
		if result.Status != "ok" {
			result.Error = "upstream returned non-2xx; classified as " + result.Status
		}
	}

	// mod3: also feed the per-channel health state machine (same as a probe).
	// This means a manual /test call can trip the 5-streak auth threshold
	// and auto-disable the channel. That's intentional — manual tests
	// are exactly when operators discover a channel is dead.
	probeRes := op.ChannelHealthProbeResult{
		StatusCode: result.UpstreamStatus,
		LatencyMs:  result.LatencyMs,
		Class:      model.ChannelHealthProbeClass(result.Status),
	}
	if doErr != nil {
		probeRes.Err = doErr
	}
	_, autoDisabled, herr := op.ChannelHealthUpdate(ctx, req.ChannelID, probeRes)
	if herr == nil && autoDisabled {
		if derr := op.ChannelEnabledManaged(req.ChannelID, false, ctx); derr != nil {
			// not fatal for the test response
		} else {
			result.AutoDisabled = true
		}
	}

	resp.Success(c, result)
}
