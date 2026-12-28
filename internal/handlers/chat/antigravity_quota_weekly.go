package chat

import (
	json "9router/proxy/internal/fastjson"
	"9router/proxy/internal/log"
	"9router/proxy/internal/providers"
	"9router/proxy/internal/translator"
	"bytes"
	"context"
	"fmt"
	"io"
	"math"
	"net/http"
	"strings"
	"time"
)

// AntigravityQuotaError bundles the inputs to HandleAntigravityQuotaError.
// Kept as a struct: the handler takes 8 inputs and positional calls proved
// error-prone to extend.
type AntigravityQuotaError struct {
	Ctx          context.Context
	Client       *http.Client
	ConnectionID string
	Status       int
	Model        string
	AccessToken  string
	ProjectID    string
}

// HandleAntigravityQuotaError handles Antigravity 409/429 errors by refreshing
// live quota and returning model resetAt.
//
// Strike breaker (upstream antigravityQuota.js): every 409/429 whose quota
// reading is optimistic (remaining > 0) or unavailable (quota API error/403)
// counts toward the pair's strikes. 3 strikes within the window block the
// connection+model pair for 15m. A body's wording is never consulted: Google
// answers a spent quota with "Resource has been exhausted (e.g. check quota)."
// and no marker field, so marker-gating left real exhaustion unstruck.
func HandleAntigravityQuotaError(p AntigravityQuotaError) *time.Time {
	if p.Status != http.StatusConflict && p.Status != http.StatusTooManyRequests {
		return nil
	}

	shortConn := shortConnID(p.ConnectionID)
	log.Info("ag_quota", "refreshing quota on error", "connection", shortConn, "status", p.Status, "model", p.Model)

	now := time.Now().UTC()
	quotas, err := RefreshAntigravityQuota(p.Ctx, p.Client, p.ConnectionID, p.AccessToken, p.ProjectID)
	if err != nil {
		quotas = nil
	}
	q, known := antigravityQuotaForModel(quotas, p.Model)

	if !known || q.RemainingPercentage > 0 {
		return strikeAntigravityQuota(p.ConnectionID, p.Model, shortConn, p.Status, q, known, now)
	}
	if !quotaEntryExhausted(q, now) {
		return nil
	}

	log.Warn("ag_quota", "quota exhausted; CACHE_BLOCK until reset", "connection", shortConn, "model", p.Model, "resetAt", q.ResetAt.Format(time.RFC3339))
	res := q.ResetAt
	return &res
}

// strikeAntigravityQuota records one strike for the connection+model pair and
// returns the 15m block deadline once the threshold is reached.
func strikeAntigravityQuota(connectionID, model, shortConn string, status int, q AntigravityModelQuota, known bool, now time.Time) *time.Time {
	key := connectionID + "|" + model
	agStrikeMu.Lock()
	defer agStrikeMu.Unlock()

	cutoff := now.Add(-agStrikeWindow)
	strikes := agStrikes[key]
	kept := make([]time.Time, 0, len(strikes)+1)
	for _, t := range strikes {
		if t.After(cutoff) {
			kept = append(kept, t)
		}
	}
	kept = append(kept, now)
	agStrikes[key] = kept
	if len(kept) < agStrikeThreshold {
		return nil
	}

	blockUntil := now.Add(agStrikeBlockDuration)
	agStrikeBlocks[key] = blockUntil
	// Store blocked quota so IsAntigravityModelBlocked sees it even after an
	// optimistic refresh resurrects the pair.
	agQuotaMu.Lock()
	if _, ok := agQuotaCache[connectionID]; !ok {
		agQuotaCache[connectionID] = make(map[string]AntigravityModelQuota)
	}
	agQuotaCache[connectionID][model] = AntigravityModelQuota{
		RemainingPercentage: 0,
		ResetAt:             blockUntil,
	}
	agQuotaMu.Unlock()

	reading := "unknown"
	if known {
		reading = fmt.Sprintf("%.0f%%", q.RemainingPercentage)
	}
	log.Warn("ag_quota", "optimistic quota strike-break: 3x error within 60s while quota optimistic, CACHE_BLOCK 15m",
		"connection", shortConn, "model", model, "status", status, "quota", reading, "blockUntil", blockUntil.Format(time.RFC3339))
	return &blockUntil
}

// ClearAntigravityStrikes clears strike history for a connection/model (called on success).
func ClearAntigravityStrikes(connectionID, model string) {
	if connectionID == "" || model == "" {
		return
	}
	keys := []string{model}
	if canonical, exists := translator.AntigravityModelSynonyms[model]; exists && canonical != model {
		keys = append(keys, canonical)
	}

	agStrikeMu.Lock()
	blocks := make(map[string]time.Time, len(keys))
	for _, k := range keys {
		if until, ok := agStrikeBlocks[connectionID+"|"+k]; ok {
			blocks[k] = until
		}
		delete(agStrikes, connectionID+"|"+k)
		delete(agStrikeBlocks, connectionID+"|"+k)
	}
	agStrikeMu.Unlock()

	// Drop the synthesized 0% entry this breaker wrote: a real upstream 0%
	// reading carries a different reset and must survive.
	if len(blocks) == 0 {
		return
	}
	agQuotaMu.Lock()
	defer agQuotaMu.Unlock()
	cached := agQuotaCache[connectionID]
	for k, until := range blocks {
		if q, ok := cached[k]; ok && q.RemainingPercentage <= 0 && q.ResetAt.Equal(until) {
			delete(cached, k)
		}
	}
}

// ParseWeeklyQuotaSummary parses retrieveUserQuotaSummary response JSON into family quotas.
func ParseWeeklyQuotaSummary(raw []byte) map[string]AntigravityWeeklyQuota {
	var payload struct {
		Groups []struct {
			DisplayName string `json:"displayName"`
			Buckets     []struct {
				BucketID          string   `json:"bucketId"`
				DisplayName       string   `json:"displayName"`
				Window            string   `json:"window"`
				Disabled          bool     `json:"disabled"`
				RemainingFraction *float64 `json:"remainingFraction"`
				ResetTime         string   `json:"resetTime"`
			} `json:"buckets"`
		} `json:"groups"`
		QuotaSummary *struct {
			Groups []struct {
				DisplayName string `json:"displayName"`
				Buckets     []struct {
					BucketID          string   `json:"bucketId"`
					DisplayName       string   `json:"displayName"`
					Window            string   `json:"window"`
					Disabled          bool     `json:"disabled"`
					RemainingFraction *float64 `json:"remainingFraction"`
					ResetTime         string   `json:"resetTime"`
				} `json:"buckets"`
			} `json:"groups"`
		} `json:"quotaSummary"`
	}

	if err := json.Unmarshal(raw, &payload); err != nil {
		return nil
	}

	groups := payload.Groups
	if len(groups) == 0 && payload.QuotaSummary != nil {
		groups = payload.QuotaSummary.Groups
	}
	if len(groups) == 0 {
		return nil
	}

	result := make(map[string]AntigravityWeeklyQuota)
	for _, g := range groups {
		gName := g.DisplayName
		isArgon := strings.Contains(strings.ToLower(gName), "argon")
		isGemini := !isArgon && strings.Contains(strings.ToLower(gName), "gemini")
		isClaudeGPT := strings.Contains(strings.ToLower(gName), "claude") || strings.Contains(strings.ToLower(gName), "gpt")
		if !isArgon && !isGemini && !isClaudeGPT {
			continue
		}

		for _, b := range g.Buckets {
			// Classify weekly vs 5h-session buckets (parity with
			// decolua/9router#4209). A disabled session bucket is kept at
			// 0 (upstream marks it disabled when weekly is hit); disabled
			// weekly buckets are truly disabled and skipped.
			windowType := strings.ToLower(b.Window)
			bText := strings.ToLower(b.BucketID + " " + b.DisplayName)
			isWeekly := windowType == "weekly" || strings.Contains(bText, "weekly")
			isSession := windowType == "5h" || windowType == "daily" ||
				strings.Contains(bText, "five hour") ||
				strings.Contains(bText, "5h") ||
				strings.Contains(bText, "daily")
			if !isWeekly && !isSession {
				continue
			}
			if b.Disabled && isWeekly {
				continue
			}
			var frac float64
			if b.Disabled {
				frac = 0
			} else if b.RemainingFraction != nil {
				frac = *b.RemainingFraction
			} else {
				// null or missing: skip the bucket so the quota stays unknown
				// rather than being reported as exhausted.
				continue
			}
			if frac < 0 {
				frac = 0
			}
			if frac > 1 {
				frac = 1
			}
			total := 1000
			remaining := int(math.Round(float64(total) * frac))
			used := total - remaining
			if used < 0 {
				used = 0
			}

			var resetAt time.Time
			if b.ResetTime != "" {
				if t, err := time.Parse(time.RFC3339, b.ResetTime); err == nil {
					resetAt = t.UTC()
				}
			}

			key := "gemini_weekly"
			dName := "Gemini (Weekly)"
			if isArgon {
				key = "gemini_argon_weekly"
				dName = "Gemini 4 Argon (Weekly)"
			} else if isClaudeGPT {
				key = "claude_gpt_weekly"
				dName = "Claude & GPT (Weekly)"
			}
			if !isWeekly {
				if isArgon {
					key = "gemini_argon_session"
					dName = "Gemini 4 Argon (5h)"
				} else if strings.HasPrefix(key, "gemini") {
					key = "gemini_session"
					dName = "Gemini (5h)"
				} else {
					key = "claude_gpt_session"
					dName = "Claude & GPT (5h)"
				}
			}

			// First matching bucket per type wins (no break: one group can
			// yield both a weekly and a session bucket).
			if _, exists := result[key]; !exists {
				entry := AntigravityWeeklyQuota{
					Used:                used,
					Total:               total,
					RemainingPercentage: frac * 100,
					ResetAt:             resetAt,
					DisplayName:         dName,
				}
				result[key] = entry
				switch key {
				case "gemini_argon_weekly":
					result["argon_weekly"] = entry
				case "gemini_argon_session":
					result["argon_session"] = entry
				}
			}
		}
	}
	return result
}

// FetchAntigravityWeeklyQuota fetches the weekly quota summary from Google's retrieveUserQuotaSummary endpoint.
func FetchAntigravityWeeklyQuota(ctx context.Context, client *http.Client, accessToken, projectID string) (map[string]AntigravityWeeklyQuota, error) {
	cacheKey := accessToken + "::" + projectID
	now := time.Now().UTC()

	agWeeklyMu.RLock()
	cached, ok := agWeeklyCache[cacheKey]
	cachedAt := agWeeklyAt[cacheKey]
	agWeeklyMu.RUnlock()
	if ok {
		if now.Sub(cachedAt) < agWeeklyTTL {
			return cached, nil
		}
		// Lazy eviction: token-rotated keys must not accumulate forever
		// (OAuth tokens refresh hourly, minting a fresh key each time).
		agWeeklyMu.Lock()
		if at, ok := agWeeklyAt[cacheKey]; ok && at.Equal(cachedAt) {
			delete(agWeeklyCache, cacheKey)
			delete(agWeeklyAt, cacheKey)
		}
		agWeeklyMu.Unlock()
	}

	url := antigravityQuotaBaseURL + "/v1internal:retrieveUserQuotaSummary"
	reqBody := map[string]any{}
	if projectID != "" {
		reqBody["project"] = projectID
	}
	bodyBytes, _ := json.Marshal(reqBody)

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(bodyBytes))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+accessToken)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("User-Agent", providers.AntigravityCLIUserAgent)
	req.Header.Set("X-Client-Name", "antigravity")
	req.Header.Set("X-Client-Version", providers.AntigravityCLIVersion)

	if client == nil {
		client = &http.Client{Timeout: 10 * time.Second}
	}

	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("retrieveUserQuotaSummary returned %d", resp.StatusCode)
	}

	respBytes, err := io.ReadAll(io.LimitReader(resp.Body, 2<<20))
	if err != nil {
		return nil, err
	}

	res := ParseWeeklyQuotaSummary(respBytes)
	if len(res) > 0 {
		agWeeklyMu.Lock()
		agWeeklyCache[cacheKey] = res
		agWeeklyAt[cacheKey] = now
		// Opportunistic sweep: drop entries older than 2x TTL so dead
		// token keys drain without a dedicated goroutine.
		cutoff := now.Add(-2 * agWeeklyTTL)
		for k, at := range agWeeklyAt {
			if at.Before(cutoff) {
				delete(agWeeklyCache, k)
				delete(agWeeklyAt, k)
			}
		}
		agWeeklyMu.Unlock()
	}
	return res, nil
}
