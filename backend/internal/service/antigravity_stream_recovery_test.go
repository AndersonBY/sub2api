package service

import (
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/Wei-Shaw/sub2api/internal/pkg/apicompat"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"
)

func TestAntigravityRecoveryPreContentTimeoutPreservesFailover(t *testing.T) {
	for _, line := range []string{"", ": upstream ping\n\n", `data: {"response":{"usageMetadata":{"promptTokenCount":8}}}` + "\n\n"} {
		t.Run(strings.TrimSpace(line), func(t *testing.T) {
			svc := newAntigravityCompatService(config.GatewayConfig{MaxLineSize: defaultMaxLineSize}, nil)
			c, recorder := newAntigravityCompatContext(http.MethodPost, "/v1/responses", nil)
			reader, writer := io.Pipe()
			defer func() { _ = reader.Close() }()
			defer func() { _ = writer.Close() }()
			if line != "" {
				go func() { _, _ = io.WriteString(writer, line) }()
			}
			result, err := svc.handleAntigravityCompatStreamWithKeepaliveInterval(c,
				&http.Response{StatusCode: http.StatusOK, Body: reader}, time.Now(), "gemini-4-carbon",
				newAntigravityResponsesStreamAdapter("gemini-4-carbon"), "test", 0, 40*time.Millisecond)
			var failover *UpstreamFailoverError
			require.ErrorAs(t, err, &failover)
			require.Nil(t, result)
			require.False(t, failover.RetryableOnSameAccount, "a spent first-output budget must not replay the same account")
			require.Empty(t, recorder.Body.String())
			require.False(t, recorder.Flushed)
			require.False(t, c.Writer.Written())
		})
	}
}

func TestAntigravityRecoveryResponsesFailureHasTerminalLifecycle(t *testing.T) {
	for _, partial := range []bool{false, true} {
		t.Run(map[bool]string{false: "after keepalive", true: "after content"}[partial], func(t *testing.T) {
			c, recorder := newAntigravityCompatContext(http.MethodPost, "/v1/responses", nil)
			writer := newAntigravityClientWriter(c.Writer, c.Writer, "test")
			adapter := newAntigravityResponsesStreamAdapter("gemini-4-carbon")
			if partial {
				adapter.Emit(&apicompat.AnthropicStreamEvent{Type: "message_start", Message: &apicompat.AnthropicResponse{ID: "resp_partial", Model: "gemini-4-carbon"}}, writer)
			} else {
				writer.Write([]byte(": ping\n\n"))
			}
			adapter.WriteError(writer, "stream_timeout")
			adapter.WriteError(writer, "stream_timeout")
			adapter.Finalize(writer)
			wire := recorder.Body.String()
			require.Equal(t, 1, strings.Count(wire, "event: response.created\n"))
			require.Equal(t, 1, strings.Count(wire, "event: response.failed\n"))
			require.NotContains(t, wire, "event: response.completed")
			require.NotContains(t, wire, "event: error\n")
			lastSequence := int64(-1)
			var responseID string
			for _, line := range strings.Split(wire, "\n") {
				if !strings.HasPrefix(line, "data: ") {
					continue
				}
				event := gjson.Parse(strings.TrimPrefix(line, "data: "))
				require.Greater(t, event.Get("sequence_number").Int(), lastSequence)
				lastSequence = event.Get("sequence_number").Int()
				if event.Get("type").String() == "response.created" {
					responseID = event.Get("response.id").String()
				}
				if event.Get("type").String() == "response.failed" {
					require.NotEmpty(t, responseID)
					require.Equal(t, responseID, event.Get("response.id").String())
					require.Equal(t, "failed", event.Get("response.status").String())
					require.Positive(t, event.Get("response.created_at").Int())
					require.Equal(t, "stream_timeout", event.Get("response.error.message").String())
				}
			}
		})
	}
}

func TestAntigravityRecoveryCommentsDoNotExtendContentIdle(t *testing.T) {
	svc := newAntigravityCompatService(config.GatewayConfig{MaxLineSize: defaultMaxLineSize, StreamDataIntervalTimeout: 1}, nil)
	c, recorder := newAntigravityCompatContext(http.MethodPost, "/v1/responses", nil)
	reader, writer := io.Pipe()
	defer func() { _ = reader.Close() }()
	defer func() { _ = writer.Close() }()
	go func() {
		_, _ = io.WriteString(writer, `data: {"response":{"candidates":[{"content":{"parts":[{"text":"partial"}]}}]}}`+"\n\n")
		ticker := time.NewTicker(20 * time.Millisecond)
		defer ticker.Stop()
		end := time.NewTimer(1500 * time.Millisecond)
		defer end.Stop()
		for {
			select {
			case <-end.C:
				_ = writer.Close()
				return
			case <-ticker.C:
				if _, err := io.WriteString(writer, ": upstream ping\n\n"); err != nil {
					return
				}
			}
		}
	}()
	_, err := svc.handleResponsesStreamingFromAntigravity(c, &http.Response{StatusCode: http.StatusOK, Body: reader}, time.Now(), "gemini-4-carbon")
	require.ErrorContains(t, err, "stream data interval timeout")
	var failover *UpstreamFailoverError
	require.False(t, errors.As(err, &failover), "partial output cannot be replayed on a second provider")
	require.Contains(t, recorder.Body.String(), "event: response.failed")
	require.NotContains(t, recorder.Body.String(), "event: response.completed")
}

func TestAntigravityRecoveryConfiguredFirstOutputBudget(t *testing.T) {
	svc := newAntigravityCompatService(config.GatewayConfig{
		MaxLineSize: defaultMaxLineSize, AntigravityCompatFirstOutputTimeoutSeconds: 1,
	}, nil)
	c, recorder := newAntigravityCompatContext(http.MethodPost, "/v1/responses", nil)
	reader, writer := io.Pipe()
	defer func() { _ = reader.Close() }()
	defer func() { _ = writer.Close() }()
	result, err := svc.handleAntigravityCompatStreamWithKeepaliveInterval(c,
		&http.Response{StatusCode: http.StatusOK, Body: reader}, time.Now().Add(-950*time.Millisecond),
		"gemini-4-carbon", newAntigravityResponsesStreamAdapter("gemini-4-carbon"), "test", 0, time.Second)
	var failover *UpstreamFailoverError
	require.ErrorAs(t, err, &failover)
	require.Equal(t, http.StatusGatewayTimeout, failover.StatusCode)
	require.False(t, failover.RetryableOnSameAccount)
	require.Nil(t, result)
	require.False(t, c.Writer.Written())
	require.Empty(t, recorder.Body.String())
}

func TestAntigravityRecoveryRealProgressKeepsStreamAlive(t *testing.T) {
	svc := newAntigravityCompatService(config.GatewayConfig{MaxLineSize: defaultMaxLineSize, StreamDataIntervalTimeout: 1}, nil)
	c, recorder := newAntigravityCompatContext(http.MethodPost, "/v1/responses", nil)
	reader, writer := io.Pipe()
	defer func() { _ = reader.Close() }()
	defer func() { _ = writer.Close() }()
	go func() {
		defer func() { _ = writer.Close() }()
		for i := 0; i < 3; i++ {
			if _, err := io.WriteString(writer, `data: {"response":{"candidates":[{"content":{"parts":[{"text":"progress"}]}}]}}`+"\n\n"); err != nil {
				return
			}
			time.Sleep(600 * time.Millisecond)
		}
		_, _ = io.WriteString(writer, `data: {"response":{"candidates":[{"finishReason":"STOP"}]}}`+"\n\n")
	}()
	_, err := svc.handleResponsesStreamingFromAntigravity(c, &http.Response{StatusCode: http.StatusOK, Body: reader}, time.Now(), "gemini-4-carbon")
	require.NoError(t, err)
	require.Contains(t, recorder.Body.String(), "event: response.completed")
	require.NotContains(t, recorder.Body.String(), "event: response.failed")
}

func TestAntigravityRecoveryHTTPStatusRouter(t *testing.T) {
	for _, partial := range []bool{false, true} {
		t.Run(map[bool]string{false: "silent primary falls back", true: "partial primary never replays"}[partial], func(t *testing.T) {
			svc := newAntigravityCompatService(config.GatewayConfig{MaxLineSize: defaultMaxLineSize}, nil)
			primary := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
				c, _ := gin.CreateTestContext(w)
				c.Request = request
				reader, writer := io.Pipe()
				defer func() { _ = reader.Close() }()
				defer func() { _ = writer.Close() }()
				if partial {
					go func() {
						_, _ = io.WriteString(writer, `data: {"response":{"candidates":[{"content":{"parts":[{"text":"primary-partial"}]}}]}}`+"\n\n")
						_ = writer.CloseWithError(io.ErrUnexpectedEOF)
					}()
				}
				_, err := svc.handleAntigravityCompatStreamWithKeepaliveInterval(c,
					&http.Response{StatusCode: http.StatusOK, Body: reader}, time.Now(), "gemini-4-carbon",
					newAntigravityResponsesStreamAdapter("gemini-4-carbon"), "test", 0, 40*time.Millisecond)
				var failover *UpstreamFailoverError
				if errors.As(err, &failover) {
					w.WriteHeader(failover.StatusCode)
					_, _ = w.Write(failover.ResponseBody)
				}
			}))
			defer primary.Close()
			var fallbackCalls atomic.Int32
			fallback := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				fallbackCalls.Add(1)
				_, _ = io.WriteString(w, "fallback-completed")
			}))
			defer fallback.Close()
			// Mirror the production router's status-only, pre-output retry boundary.
			router := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				for i, target := range []string{primary.URL, fallback.URL} {
					response, err := http.Post(target, "application/json", strings.NewReader(`{"input":"synthetic"}`))
					if err != nil {
						http.Error(w, err.Error(), http.StatusBadGateway)
						return
					}
					if i == 0 && response.StatusCode >= 500 {
						_ = response.Body.Close()
						continue
					}
					w.WriteHeader(response.StatusCode)
					_, _ = io.Copy(w, response.Body)
					_ = response.Body.Close()
					return
				}
			}))
			defer router.Close()
			client := &http.Client{Timeout: 2 * time.Second}
			response, err := client.Get(router.URL)
			require.NoError(t, err)
			defer func() { _ = response.Body.Close() }()
			body, err := io.ReadAll(response.Body)
			require.NoError(t, err)
			if partial {
				require.Zero(t, fallbackCalls.Load())
				require.Contains(t, string(body), "primary-partial")
				require.Contains(t, string(body), "event: response.failed")
			} else {
				require.Equal(t, int32(1), fallbackCalls.Load())
				require.Equal(t, "fallback-completed", string(body))
			}
		})
	}
}
