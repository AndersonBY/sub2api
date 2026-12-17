package service

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"
)

func TestAntigravityCompatResponsesThinkingConfig(t *testing.T) {
	tests := []struct {
		name, effort, summary, model, mapped, level string
		stream, thoughts                            bool
		wantMax                                     int64
	}{
		{name: "high auto", effort: "high", summary: "auto", stream: true, level: "", thoughts: true, wantMax: 11240},
		{name: "high concise", effort: "high", summary: "concise", stream: true, level: "", thoughts: true, wantMax: 11240},
		{name: "high detailed", effort: "high", summary: "detailed", stream: true, level: "", thoughts: true, wantMax: 11240},
		{name: "nonstream summary", effort: "high", summary: "auto", level: "", thoughts: true, wantMax: 11240},
		{name: "summary omitted", effort: "high", stream: true, level: "", wantMax: 11240},
		{name: "summary none", effort: "high", summary: "none", stream: true, level: "", wantMax: 11240},
		{name: "summary null", effort: "high", summary: "null", stream: true, level: "", wantMax: 11240},
		{name: "low still returns requested summary", effort: "low", summary: "auto", stream: true, level: "", thoughts: true},
		{name: "medium retains existing model fallback", effort: "medium", summary: "auto", stream: true, level: "", thoughts: true, wantMax: 5096},
		{name: "none uses supported minimum without summary", effort: "none", summary: "auto", stream: true, level: "", wantMax: 11240},
		{name: "minimal uses supported minimum", effort: "minimal", summary: "auto", stream: true, level: "", thoughts: true, wantMax: 11240},
		{name: "missing effort follows selected high model", summary: "auto", stream: true, level: "", thoughts: true},
		{name: "missing reasoning follows selected high model", stream: true, level: ""},
		{name: "selected low model default", model: "gemini-3.8-flash", mapped: "gemini-3.8-flash-low", stream: true, level: ""},
		{name: "tiered keeps dynamic default", model: "gemini-3.8-flash", mapped: "gemini-3.8-flash-tiered", summary: "auto", stream: true, thoughts: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			model, mapped := tt.model, tt.mapped
			if model == "" {
				model, mapped = "gemini-4-argon", "gemini-4-argon-high"
			}
			body := map[string]any{
				"model": model, "input": "Reply briefly.", "stream": tt.stream,
				"max_output_tokens": 2048,
				"tools": []any{
					map[string]any{"type": "function", "name": "lookup_fixture", "parameters": map[string]any{"type": "object"}},
					map[string]any{"type": "web_search"},
				},
			}
			reasoning := map[string]any{}
			if tt.effort != "" {
				reasoning["effort"] = tt.effort
			}
			if tt.summary == "null" {
				reasoning["summary"] = nil
			} else if tt.summary != "" {
				reasoning["summary"] = tt.summary
			}
			if len(reasoning) > 0 {
				body["reasoning"] = reasoning
			}
			raw, err := json.Marshal(body)
			require.NoError(t, err)
			upstream := &queuedHTTPUpstreamStub{responses: []*http.Response{antigravityCompatSuccessResponse()}}
			svc := newAntigravityCompatService(config.GatewayConfig{MaxLineSize: defaultMaxLineSize}, upstream)
			account := newAntigravityCompatAccount(AccountTypeOAuth)
			account.Credentials["model_mapping"] = map[string]any{model: mapped}
			c, recorder := newAntigravityCompatContext(http.MethodPost, "/v1/responses", raw)
			_, err = svc.ForwardAsResponses(context.Background(), c, account, raw, nil)
			require.NoError(t, err)
			require.Equal(t, http.StatusOK, recorder.Code)
			require.Len(t, upstream.requestBodies, 1)
			wire := upstream.requestBodies[0]
			require.Equal(t, mapped, gjson.GetBytes(wire, "model").String(), "do not change account routing")
			tc := gjson.GetBytes(wire, "request.generationConfig.thinkingConfig")
			require.Equal(t, tt.level, tc.Get("thinkingLevel").String())
			require.Equal(t, tt.thoughts, tc.Get("includeThoughts").Bool())
			require.False(t, tc.Get("thinkingBudget").Exists())
			wantMax := tt.wantMax
			if wantMax == 0 {
				wantMax = 2048
			}
			require.Equal(t, wantMax, gjson.GetBytes(wire, "request.generationConfig.maxOutputTokens").Int())
			require.Equal(t, "lookup_fixture", gjson.GetBytes(wire, "request.tools.0.functionDeclarations.0.name").String())
			require.False(t, gjson.GetBytes(wire, "request.tools.0.googleSearch").Exists())
		})
	}
}

func TestAntigravityCompatChatThinkingConfig(t *testing.T) {
	for _, tt := range []struct {
		name, effort, level string
		stream, thoughts    bool
	}{
		{name: "stream high", effort: "high", level: "", stream: true, thoughts: true},
		{name: "stream low", effort: "low", level: "", stream: true, thoughts: true},
		{name: "stream none", effort: "none", level: "", stream: true},
		{name: "nonstream high", effort: "high", level: ""},
	} {
		t.Run(tt.name, func(t *testing.T) {
			body, err := json.Marshal(map[string]any{
				"model": "gemini-4-argon", "stream": tt.stream, "reasoning_effort": tt.effort,
				"messages": []any{map[string]any{"role": "user", "content": "Reply briefly."}},
			})
			require.NoError(t, err)
			upstream := &queuedHTTPUpstreamStub{responses: []*http.Response{antigravityCompatSuccessResponse()}}
			svc := newAntigravityCompatService(config.GatewayConfig{MaxLineSize: defaultMaxLineSize}, upstream)
			account := newAntigravityCompatAccount(AccountTypeOAuth)
			account.Credentials["model_mapping"] = map[string]any{"gemini-4-argon": "gemini-4-argon-high"}
			c, _ := newAntigravityCompatContext(http.MethodPost, "/v1/chat/completions", body)
			_, err = svc.ForwardAsChatCompletions(context.Background(), c, account, body, nil)
			require.NoError(t, err)
			require.Len(t, upstream.requestBodies, 1)
			tc := gjson.GetBytes(upstream.requestBodies[0], "request.generationConfig.thinkingConfig")
			require.Equal(t, tt.level, tc.Get("thinkingLevel").String())
			require.Equal(t, tt.thoughts, tc.Get("includeThoughts").Bool())
		})
	}
}

func TestBuildAntigravityCompatThinkingDisabledWins(t *testing.T) {
	body := []byte(`{"messages":[{"role":"user","content":"hi"}],"thinking":{"type":"disabled"},"output_config":{"effort":"high"}}`)
	wire, err := (&AntigravityGatewayService{}).buildAntigravityCompatGeminiBody(context.Background(), body, nil, "project-1", "gemini-4-argon", true)
	require.NoError(t, err)
	tc := gjson.GetBytes(wire, "request.generationConfig.thinkingConfig")
	require.Equal(t, "low", tc.Get("thinkingLevel").String())
	require.False(t, tc.Get("includeThoughts").Bool())
}

func TestAntigravityCompatResponsesThoughtsStaySeparateThroughToolContinuation(t *testing.T) {
	first := `data: {"response":{"candidates":[{"content":{"parts":[{"thought":true,"text":"Compare the fixture before answering."}]}}]}}` + "\n\n" +
		`data: {"response":{"candidates":[{"content":{"parts":[{"functionCall":{"id":"fixture_call","name":"lookup_fixture","args":{}}}]},"finishReason":"STOP"}],"usageMetadata":{"promptTokenCount":8,"candidatesTokenCount":3,"thoughtsTokenCount":5}}}` + "\n\n"
	upstream := &queuedHTTPUpstreamStub{responses: []*http.Response{
		{StatusCode: http.StatusOK, Header: http.Header{"Content-Type": []string{"text/event-stream"}}, Body: io.NopCloser(strings.NewReader(first))},
		antigravityCompatSuccessResponse(),
	}}
	svc := newAntigravityCompatService(config.GatewayConfig{MaxLineSize: defaultMaxLineSize}, upstream)
	account := newAntigravityCompatAccount(AccountTypeOAuth)
	account.Credentials["model_mapping"] = map[string]any{"gemini-4-argon": "gemini-4-argon-high"}
	body := map[string]any{
		"model": "gemini-4-argon", "stream": true,
		"reasoning": map[string]any{"effort": "high", "summary": "auto"},
		"input":     []any{map[string]any{"role": "user", "content": "Use the fixture."}},
		"tools":     []any{map[string]any{"type": "function", "name": "lookup_fixture", "parameters": map[string]any{"type": "object"}}},
	}
	raw, err := json.Marshal(body)
	require.NoError(t, err)
	c, recorder := newAntigravityCompatContext(http.MethodPost, "/v1/responses", raw)
	_, err = svc.ForwardAsResponses(context.Background(), c, account, raw, nil)
	require.NoError(t, err)
	var reasoning, visible strings.Builder
	var output []any
	for _, line := range strings.Split(recorder.Body.String(), "\n") {
		payload, ok := strings.CutPrefix(line, "data: ")
		if !ok {
			continue
		}
		switch gjson.Get(payload, "type").String() {
		case "response.reasoning_summary_text.delta":
			_, _ = reasoning.WriteString(gjson.Get(payload, "delta").String())
		case "response.output_text.delta":
			_, _ = visible.WriteString(gjson.Get(payload, "delta").String())
		case "response.completed":
			require.NoError(t, json.Unmarshal([]byte(gjson.Get(payload, "response.output").Raw), &output))
		}
	}
	require.Equal(t, "Compare the fixture before answering.", reasoning.String())
	require.Empty(t, visible.String())
	require.NotEmpty(t, output)
	input := append([]any{map[string]any{"role": "user", "content": "Use the fixture."}}, output...)
	input = append(input, map[string]any{"type": "function_call_output", "call_id": "fixture_call", "output": "ok"})
	body["input"] = input
	raw, err = json.Marshal(body)
	require.NoError(t, err)
	c, recorder = newAntigravityCompatContext(http.MethodPost, "/v1/responses", raw)
	_, err = svc.ForwardAsResponses(context.Background(), c, account, raw, nil)
	require.NoError(t, err)
	require.Contains(t, recorder.Body.String(), `"type":"response.completed"`)
	require.NotContains(t, recorder.Body.String(), "Compare the fixture")
	require.Len(t, upstream.requestBodies, 2)
	for _, wire := range upstream.requestBodies {
		tc := gjson.GetBytes(wire, "request.generationConfig.thinkingConfig")
		require.Equal(t, "", tc.Get("thinkingLevel").String())
		require.True(t, tc.Get("includeThoughts").Bool())
	}
	require.Contains(t, string(upstream.requestBodies[1]), `"functionResponse"`)
}
