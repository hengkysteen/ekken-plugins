package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"html"
	"math"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	"github.com/gorilla/websocket"
)

const (
	defaultTrustedClientToken = "6A5AA1D4EAFF4E9FB37E23D68491D6F4"
	defaultSecMsGecVersion    = "2-143.0.3650.75"
	edgeWSEndpoint            = "wss://speech.platform.bing.com/consumer/speech/synthesize/readaloud/edge/v1"
	edgeVoicesEndpoint        = "https://speech.platform.bing.com/consumer/speech/synthesize/readaloud/voices/list"
	defaultVoice              = "en-US-AriaNeural"
)

type WordBoundary struct {
	Word  string  `json:"word"`
	Start float64 `json:"start"`
	End   float64 `json:"end"`
}

type SynthesizeOptions struct {
	Text        string
	Voice       string
	Speed       float64
	Pitch       string
	Volume      string
	OutputPath  string
	SaveTimings bool
	ClientToken string
}

type SynthesizeResult struct {
	OutputPath  string `json:"output_path"`
	Format      string `json:"format"`
	Voice       string `json:"voice"`
	Speed       float64 `json:"speed"`
	Bytes       int    `json:"bytes"`
	WordCount   int    `json:"word_count"`
	TimingsPath string `json:"timings_path,omitempty"`
}

type EdgeVoice struct {
	ShortName    string `json:"short_name"`
	FriendlyName string `json:"friendly_name"`
	Locale       string `json:"locale"`
	Gender       string `json:"gender"`
	Status       string `json:"status,omitempty"`
}

func wordTimingsPath(audioPath string) string {
	ext := filepath.Ext(audioPath)
	return strings.TrimSuffix(audioPath, ext) + ".words.json"
}

func synthesizeSpeech(ctx context.Context, opts SynthesizeOptions) (SynthesizeResult, error) {
	text := normalizePacingText(opts.Text)
	if text == "" {
		return SynthesizeResult{}, fmt.Errorf("text is required")
	}

	outPath := strings.TrimSpace(opts.OutputPath)
	if outPath == "" {
		return SynthesizeResult{}, fmt.Errorf("output_path is required")
	}

	voice := strings.TrimSpace(opts.Voice)
	if voice == "" {
		voice = defaultVoice
	}

	speed := opts.Speed
	if speed <= 0 {
		speed = 1.0
	}

	pitch := strings.TrimSpace(opts.Pitch)
	if pitch == "" {
		pitch = "+0Hz"
	}

	volume := strings.TrimSpace(opts.Volume)
	if volume == "" {
		volume = "+0%"
	}

	token := strings.TrimSpace(opts.ClientToken)
	if token == "" {
		token = defaultTrustedClientToken
	}

	if err := os.MkdirAll(filepath.Dir(outPath), 0o755); err != nil {
		return SynthesizeResult{}, fmt.Errorf("create output directory: %w", err)
	}

	conn, err := dialEdgeWS(ctx, edgeWSEndpoint, token, defaultSecMsGecVersion, 0)
	if err != nil {
		return SynthesizeResult{}, err
	}
	defer conn.Close()

	stopClose := context.AfterFunc(ctx, func() { _ = conn.Close() })
	defer stopClose()

	timestamp := time.Now().UTC().Format("Mon Jan 02 2006 15:04:05 GMT+0000 (Coordinated Universal Time)")
	configMsg := fmt.Sprintf(
		"X-Timestamp:%s\r\nContent-Type:application/json; charset=utf-8\r\nPath:speech.config\r\n\r\n"+
			`{"context":{"synthesis":{"audio":{"metadataoptions":{"sentenceBoundaryEnabled":"false","wordBoundaryEnabled":"true"},"outputFormat":"audio-24khz-48kbitrate-mono-mp3"}}}}`,
		timestamp,
	)
	if err := conn.WriteMessage(websocket.TextMessage, []byte(configMsg)); err != nil {
		return SynthesizeResult{}, fmt.Errorf("edge tts write config: %w", err)
	}

	ratePct := int(math.Round((speed - 1.0) * 100))
	rateStr := fmt.Sprintf("%+d%%", ratePct)
	xmlLang := voiceLocale(voice)
	ssml := fmt.Sprintf(
		"<speak version='1.0' xmlns='http://www.w3.org/2001/10/synthesis' xml:lang='%s'>"+
			"<voice name='%s'><prosody pitch='%s' rate='%s' volume='%s'>%s</prosody></voice></speak>",
		html.EscapeString(xmlLang),
		html.EscapeString(voice),
		html.EscapeString(pitch),
		html.EscapeString(rateStr),
		html.EscapeString(volume),
		html.EscapeString(text),
	)
	ssmlMsg := fmt.Sprintf(
		"X-RequestId:%s\r\nContent-Type:application/ssml+xml\r\nX-Timestamp:%sZ\r\nPath:ssml\r\n\r\n%s",
		randomHex(16), timestamp, ssml,
	)
	if err := conn.WriteMessage(websocket.TextMessage, []byte(ssmlMsg)); err != nil {
		return SynthesizeResult{}, fmt.Errorf("edge tts write ssml: %w", err)
	}

	var mp3Buf bytes.Buffer
	var boundaries []WordBoundary
	for {
		msgType, data, err := conn.ReadMessage()
		if err != nil {
			if ctx.Err() != nil {
				return SynthesizeResult{}, ctx.Err()
			}
			return SynthesizeResult{}, fmt.Errorf("edge tts read: %w", err)
		}
		if msgType == websocket.TextMessage {
			textMsg := string(data)
			if strings.Contains(textMsg, "Path:turn.end") {
				break
			}
			if strings.Contains(textMsg, "Path:audio.metadata") {
				boundaries = append(boundaries, parseEdgeWordBoundaries(textMsg)...)
			}
		} else if msgType == websocket.BinaryMessage && len(data) >= 2 {
			headerLen := int(data[0])<<8 | int(data[1])
			if 2+headerLen < len(data) {
				headerStr := string(data[2 : 2+headerLen])
				if strings.Contains(headerStr, "Path:audio") {
					mp3Buf.Write(data[2+headerLen:])
				}
			}
		}
	}

	if mp3Buf.Len() == 0 {
		return SynthesizeResult{}, fmt.Errorf("edge tts returned empty audio")
	}

	format := "mp3"
	if strings.EqualFold(filepath.Ext(outPath), ".wav") {
		format = "wav"
		tmpMP3 := outPath + ".tmp.mp3"
		if err := os.WriteFile(tmpMP3, mp3Buf.Bytes(), 0o644); err != nil {
			return SynthesizeResult{}, fmt.Errorf("write temp mp3: %w", err)
		}
		defer os.Remove(tmpMP3)

		if err := convertToWAV24k(ctx, tmpMP3, outPath); err != nil {
			return SynthesizeResult{}, err
		}
	} else {
		if err := os.WriteFile(outPath, mp3Buf.Bytes(), 0o644); err != nil {
			return SynthesizeResult{}, fmt.Errorf("write audio file: %w", err)
		}
	}

	stat, _ := os.Stat(outPath)
	outBytes := mp3Buf.Len()
	if stat != nil {
		outBytes = int(stat.Size())
	}

	timingsFile := ""
	if opts.SaveTimings && len(boundaries) > 0 {
		timingsFile = wordTimingsPath(outPath)
		if b, err := json.MarshalIndent(boundaries, "", "  "); err == nil {
			_ = os.WriteFile(timingsFile, b, 0o644)
		}
	}

	return SynthesizeResult{
		OutputPath:  outPath,
		Format:      format,
		Voice:       voice,
		Speed:       speed,
		Bytes:       outBytes,
		WordCount:   len(boundaries),
		TimingsPath: timingsFile,
	}, nil
}

func listEdgeVoices(ctx context.Context, localeFilter, genderFilter, clientToken string) ([]EdgeVoice, error) {
	token := strings.TrimSpace(clientToken)
	if token == "" {
		token = defaultTrustedClientToken
	}

	reqURL := fmt.Sprintf("%s?trustedclienttoken=%s", edgeVoicesEndpoint, url.QueryEscape(token))
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, reqURL, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("User-Agent", "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/143.0.0.0 Safari/537.36 Edg/143.0.0.0")
	req.Header.Set("Accept", "application/json")

	client := &http.Client{Timeout: 20 * time.Second}
	resp, err := client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("fetch voices list: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("voices list returned HTTP %d", resp.StatusCode)
	}

	var raw []struct {
		ShortName    string `json:"ShortName"`
		FriendlyName string `json:"FriendlyName"`
		Locale       string `json:"Locale"`
		Gender       string `json:"Gender"`
		Status       string `json:"Status"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&raw); err != nil {
		return nil, fmt.Errorf("decode voices list: %w", err)
	}

	localeFilter = strings.ToLower(strings.TrimSpace(localeFilter))
	genderFilter = strings.ToLower(strings.TrimSpace(genderFilter))

	out := make([]EdgeVoice, 0, len(raw))
	for _, v := range raw {
		if localeFilter != "" && !strings.HasPrefix(strings.ToLower(v.Locale), localeFilter) {
			continue
		}
		if genderFilter != "" && strings.ToLower(v.Gender) != genderFilter {
			continue
		}
		out = append(out, EdgeVoice{
			ShortName:    v.ShortName,
			FriendlyName: v.FriendlyName,
			Locale:       v.Locale,
			Gender:       v.Gender,
			Status:       v.Status,
		})
	}
	return out, nil
}

func dialEdgeWS(ctx context.Context, endpoint, token, gecVer string, clockSkewSec float64) (*websocket.Conn, error) {
	connID := randomHex(16)
	gec := generateSecMsGECv2WithToken(token, clockSkewSec)
	wsURL := fmt.Sprintf("%s?TrustedClientToken=%s&Sec-MS-GEC=%s&Sec-MS-GEC-Version=%s&ConnectionId=%s",
		endpoint, token, gec, gecVer, connID)

	headers := http.Header{}
	headers.Set("Pragma", "no-cache")
	headers.Set("Cache-Control", "no-cache")
	headers.Set("Origin", "chrome-extension://jdiccldimpdaibmpdkjnbmckianbfold")
	headers.Set("Accept-Language", "en-US,en;q=0.9")
	headers.Set("Cookie", "muid="+strings.ToUpper(randomHex(16))+";")
	headers.Set("User-Agent", "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/143.0.0.0 Safari/537.36 Edg/143.0.0.0")

	dialer := websocket.Dialer{
		Proxy:            edgeProxyFunc,
		HandshakeTimeout: 20 * time.Second,
	}
	conn, resp, err := dialer.DialContext(ctx, wsURL, headers)
	if err == nil {
		return conn, nil
	}

	// On HTTP 403, adjust Sec-MS-GEC using server Date header (handles local clock skew) and retry once.
	if resp != nil && resp.StatusCode == http.StatusForbidden && clockSkewSec == 0 {
		if dateHeader := resp.Header.Get("Date"); dateHeader != "" {
			if serverTime, parseErr := http.ParseTime(dateHeader); parseErr == nil {
				skew := serverTime.Sub(time.Now().UTC()).Seconds()
				if math.Abs(skew) >= 1 {
					return dialEdgeWS(ctx, endpoint, token, gecVer, skew)
				}
			}
		}
		return nil, fmt.Errorf("edge tts dial HTTP 403 (Date=%q): %w", resp.Header.Get("Date"), err)
	}
	if resp != nil {
		return nil, fmt.Errorf("edge tts dial HTTP %d: %w", resp.StatusCode, err)
	}
	return nil, fmt.Errorf("edge tts dial: %w", err)
}

func edgeProxyFunc(req *http.Request) (*url.URL, error) {
	checkReq := req
	if req != nil && req.URL != nil && (req.URL.Scheme == "wss" || req.URL.Scheme == "ws") {
		cloned := *req
		uCopy := *req.URL
		if uCopy.Scheme == "wss" {
			uCopy.Scheme = "https"
		} else {
			uCopy.Scheme = "http"
		}
		cloned.URL = &uCopy
		checkReq = &cloned
	}
	return http.ProxyFromEnvironment(checkReq)
}

func convertToWAV24k(ctx context.Context, inputMP3, outputWAV string) error {
	ffmpeg, err := exec.LookPath("ffmpeg")
	if err != nil {
		return fmt.Errorf("ffmpeg is required for .wav output (or use .mp3 output_path instead): %w", err)
	}
	cmd := exec.CommandContext(ctx, ffmpeg, "-y", "-i", inputMP3, "-ar", "24000", "-ac", "1", "-c:a", "pcm_s16le", outputWAV)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		return fmt.Errorf("ffmpeg wav conversion failed: %s (%w)", strings.TrimSpace(stderr.String()), err)
	}
	return nil
}

func parseEdgeWordBoundaries(msg string) []WordBoundary {
	idx := strings.Index(msg, "\r\n\r\n")
	if idx < 0 {
		return nil
	}
	body := strings.TrimSpace(msg[idx+4:])
	var payload struct {
		Metadata []struct {
			Type string `json:"Type"`
			Data struct {
				Offset   int64 `json:"Offset"`
				Duration int64 `json:"Duration"`
				Text     struct {
					Text string `json:"Text"`
				} `json:"text"`
			} `json:"Data"`
		} `json:"Metadata"`
	}
	if err := json.Unmarshal([]byte(body), &payload); err != nil {
		return nil
	}
	var out []WordBoundary
	for _, m := range payload.Metadata {
		if m.Type != "WordBoundary" {
			continue
		}
		word := strings.TrimSpace(m.Data.Text.Text)
		if word == "" {
			continue
		}
		startSec := float64(m.Data.Offset) / 1e7
		durSec := float64(m.Data.Duration) / 1e7
		if durSec < 0.05 {
			durSec = 0.05
		}
		out = append(out, WordBoundary{
			Word:  word,
			Start: startSec,
			End:   startSec + durSec,
		})
	}
	return out
}

func normalizePacingText(text string) string {
	text = strings.NewReplacer(" — ", ", ", "—", ", ", " – ", ", ").Replace(text)
	return strings.Join(strings.Fields(text), " ")
}

func voiceLocale(voice string) string {
	parts := strings.Split(voice, "-")
	if len(parts) >= 2 {
		return parts[0] + "-" + parts[1]
	}
	return "en-US"
}

func randomHex(nBytes int) string {
	b := make([]byte, nBytes)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}
