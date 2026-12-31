package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"reflect"
	"regexp"
	"strconv"
	"strings"
	"time"
)

type ExecuteRequest struct {
	Kind    string                 `json:"kind"`
	TypeID  string                 `json:"type_id"`
	Config  map[string]interface{} `json:"config"`
	Context ExecuteContext         `json:"context"`
}

type ExecuteContext struct {
	WorkflowID string                 `json:"workflow_id"`
	Iteration  int                    `json:"iteration"`
	Variables  map[string]interface{} `json:"variables"`
}

type ExecuteResponse struct {
	Handle   string                 `json:"handle"`
	Response interface{}            `json:"response,omitempty"`
	Metadata map[string]interface{} `json:"metadata,omitempty"`
	Error    string                 `json:"error,omitempty"`
}

func main() {
	var req ExecuteRequest
	if err := json.NewDecoder(os.Stdin).Decode(&req); err != nil {
		writeResponse(ExecuteResponse{
			Handle: "error",
			Error:  fmt.Sprintf("invalid plugin request JSON: %v", err),
		})
		return
	}

	ctx, cancel := context.WithTimeout(context.Background(), 55*time.Second)
	defer cancel()

	action := strings.ToLower(strings.TrimSpace(strConfig(req.Config, "action", req.Context.Variables)))
	switch action {
	case "", "synthesize", "synthesize speech":
		voice := strConfig(req.Config, "voice", req.Context.Variables)
		if strings.EqualFold(strings.TrimSpace(voice), "custom") {
			voice = strConfig(req.Config, "custom_voice", req.Context.Variables)
		}
		res, err := synthesizeSpeech(ctx, SynthesizeOptions{
			Text:        strConfig(req.Config, "text", req.Context.Variables),
			Voice:       voice,
			Speed:       floatConfig(req.Config, "speed", 0.95),
			Pitch:       formatSignedUnit(req.Config, "pitch", "Hz", req.Context.Variables),
			Volume:      formatSignedUnit(req.Config, "volume", "%", req.Context.Variables),
			OutputPath:  strConfig(req.Config, "output_path", req.Context.Variables),
			SaveTimings: boolConfig(req.Config, "save_timings"),
			ClientToken: strConfig(req.Config, "client_token", req.Context.Variables),
		})
		if err != nil {
			writeResponse(ExecuteResponse{Handle: "error", Error: err.Error()})
			return
		}
		writeResponse(ExecuteResponse{
			Handle:   "success",
			Response: res,
			Metadata: map[string]interface{}{
				"type": map[string]string{"mime": "application/json", "charset": "utf-8"},
			},
		})
	case "list_voices", "list voices":
		voices, err := listEdgeVoices(
			ctx,
			strConfig(req.Config, "locale", req.Context.Variables),
			strConfig(req.Config, "gender", req.Context.Variables),
			strConfig(req.Config, "client_token", req.Context.Variables),
		)
		if err != nil {
			writeResponse(ExecuteResponse{Handle: "error", Error: err.Error()})
			return
		}
		writeResponse(ExecuteResponse{
			Handle: "success",
			Response: map[string]interface{}{
				"count":  len(voices),
				"voices": voices,
			},
			Metadata: map[string]interface{}{
				"type": map[string]string{"mime": "application/json", "charset": "utf-8"},
			},
		})
	default:
		writeResponse(ExecuteResponse{
			Handle: "error",
			Error:  fmt.Sprintf("unknown action: %s", action),
		})
	}
}

func writeResponse(resp ExecuteResponse) {
	_ = json.NewEncoder(os.Stdout).Encode(resp)
}

func strConfig(cfg map[string]interface{}, key string, vars map[string]interface{}) string {
	raw, ok := cfg[key]
	if !ok || raw == nil {
		return ""
	}
	s, ok := raw.(string)
	if !ok {
		s = fmt.Sprintf("%v", raw)
	}
	return resolveTemplate(s, vars)
}

func floatConfig(cfg map[string]interface{}, key string, fallback float64) float64 {
	raw, ok := cfg[key]
	if !ok || raw == nil {
		return fallback
	}
	switch v := raw.(type) {
	case float64:
		return v
	case int:
		return float64(v)
	case string:
		if parsed, err := strconv.ParseFloat(strings.TrimSpace(v), 64); err == nil {
			return parsed
		}
	}
	return fallback
}

func formatSignedUnit(cfg map[string]interface{}, key, unit string, vars map[string]interface{}) string {
	raw, ok := cfg[key]
	if !ok || raw == nil {
		return "+0" + unit
	}
	switch v := raw.(type) {
	case float64:
		return fmt.Sprintf("%+d%s", int(v), unit)
	case int:
		return fmt.Sprintf("%+d%s", v, unit)
	case string:
		s := strings.TrimSpace(resolveTemplate(v, vars))
		if s == "" {
			return "+0" + unit
		}
		if n, err := strconv.ParseFloat(s, 64); err == nil {
			return fmt.Sprintf("%+d%s", int(n), unit)
		}
		return s
	default:
		return "+0" + unit
	}
}

func boolConfig(cfg map[string]interface{}, key string) bool {
	raw, ok := cfg[key]
	if !ok || raw == nil {
		return false
	}
	if b, ok := raw.(bool); ok {
		return b
	}
	return false
}

var placeholderRe = regexp.MustCompile(`\{\{\s*([^{}]+?)\s*\}\}`)

func resolveTemplate(input string, vars map[string]interface{}) string {
	if len(vars) == 0 || !strings.Contains(input, "{{") {
		return input
	}
	return placeholderRe.ReplaceAllStringFunc(input, func(match string) string {
		sub := placeholderRe.FindStringSubmatch(match)
		if len(sub) != 2 {
			return match
		}
		expr := strings.TrimSpace(sub[1])
		val, ok := resolveVarExpr(expr, vars)
		if !ok {
			return match
		}
		switch v := val.(type) {
		case string:
			return v
		case nil:
			return ""
		case float64, int, int64, bool:
			return fmt.Sprintf("%v", v)
		default:
			if b, err := json.Marshal(v); err == nil {
				return string(b)
			}
			return fmt.Sprintf("%v", v)
		}
	})
}

func resolveVarExpr(expr string, vars map[string]interface{}) (interface{}, bool) {
	if val, ok := vars[expr]; ok {
		return val, true
	}
	bestKey := ""
	for k := range vars {
		if len(k) <= len(bestKey) || len(k) >= len(expr) {
			continue
		}
		if strings.HasPrefix(expr, k) && (expr[len(k)] == '.' || expr[len(k)] == '[') {
			bestKey = k
		}
	}
	if bestKey == "" {
		return nil, false
	}
	rest := expr[len(bestKey):]
	cur := vars[bestKey]
	i := 0
	for i < len(rest) {
		if cur == nil {
			return nil, false
		}
		var key string
		var idx int
		var isBracket, hasIdx bool
		switch rest[i] {
		case '.':
			i++
			start := i
			for i < len(rest) && rest[i] != '.' && rest[i] != '[' {
				i++
			}
			if i == start {
				return nil, false
			}
			key = rest[start:i]
			if n, err := strconv.Atoi(key); err == nil && n >= 0 {
				idx = n
				hasIdx = true
			}
		case '[':
			i++
			start := i
			for i < len(rest) && rest[i] != ']' {
				i++
			}
			if i >= len(rest) || i == start {
				return nil, false
			}
			key = rest[start:i]
			i++
			n, err := strconv.Atoi(key)
			if err != nil || n < 0 {
				return nil, false
			}
			idx = n
			isBracket = true
			hasIdx = true
		default:
			return nil, false
		}

		rv := reflect.ValueOf(cur)
		switch rv.Kind() {
		case reflect.Map:
			if isBracket {
				return nil, false
			}
			mv := rv.MapIndex(reflect.ValueOf(key))
			if !mv.IsValid() {
				return nil, false
			}
			cur = mv.Interface()
		case reflect.Slice, reflect.Array:
			if !hasIdx || idx >= rv.Len() {
				return nil, false
			}
			cur = rv.Index(idx).Interface()
		default:
			return nil, false
		}
	}
	return cur, true
}
