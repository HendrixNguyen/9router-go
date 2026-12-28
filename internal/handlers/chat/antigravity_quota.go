package chat

import (
	"9router/proxy/internal/log"
	"9router/proxy/internal/translator"
	"strings"
	"sync"
	"time"

	"github.com/samber/lo"
)

// AntigravityModelQuota represents live quota information for a single model on an Antigravity connection.
type AntigravityModelQuota struct {
	RemainingPercentage float64   `json:"remainingPercentage"`
	ResetAt             time.Time `json:"resetAt"`
}

// AntigravityWeeklyQuota holds parsed weekly quota values for a model family.
type AntigravityWeeklyQuota struct {
	Used                int       `json:"used"`
	Total               int       `json:"total"`
	RemainingPercentage float64   `json:"remainingPercentage"`
	ResetAt             time.Time `json:"resetAt"`
	DisplayName         string    `json:"displayName"`
}

// antigravityQuotaBaseURL hosts the v1internal:fetchAvailableModels discovery RPC.
// Discovery stays on PROD (parity with the Next.js reference); the daily host only
// serves chat traffic. A var (not const) so tests can point it at a local server.
var antigravityQuotaBaseURL = "https://cloudcode-pa.googleapis.com"

var (
	agQuotaMu    sync.RWMutex
	agQuotaCache = make(map[string]map[string]AntigravityModelQuota) // connectionID -> model -> quota
	// agRosterCache mirrors OMP dynamic-models-authoritative: the account's
	// served roster from fetchAvailableModels. Bundled catalog rows that
	// the account does not serve must be blocked before routing, or every
	// request to them 404s at Cloud Code.
	agRosterMu    sync.RWMutex
	agRosterCache = make(map[string]map[string]struct{}) // connectionID -> served model id set
	// agRosterMissBlocked records (connection, model) pairs the upstream itself
	// answered 404 for. The discovery roster is ADVISORY: a tiered account can
	// serve a model the RPC never lists — gemini-4-carbon answered 200 on
	// daily-cloudcode-pa for an account whose fetchAvailableModels omits it —
	// and trusting the roster alone parked a working model until the process
	// restarted. Absence from the roster now costs one request; only an actual
	// 404 parks the pair.
	agRosterMissMu       sync.RWMutex
	agRosterMissBlocked  = make(map[string]time.Time) // connectionID|model -> blockUntil
	agRosterMissBlockTTL = 6 * time.Hour
	// The model half of that key comes from the request, so a caller naming
	// model after model could otherwise grow the map without bound. Sized for
	// the models one account can plausibly be refused, and the write path
	// sweeps expired rows before it refuses anything.
	agRosterMissMaxEntries  = 512
	agRosterMissMaxModelLen = 128
	agLastRefreshAt         = make(map[string]time.Time) // connectionID -> last refresh timestamp
	agInflightMu            sync.Mutex
	agInflight              = make(map[string]chan struct{}) // connectionID -> in-flight barrier channel

	// MinAntigravityQuotaRefreshInterval prevents hammering quota API during 429 bursts.
	MinAntigravityQuotaRefreshInterval = 30 * time.Second

	// Strike-breaker for optimistic quota (PR #3684): when quota reports >0 but we keep getting 429,
	// after 3 consecutive 429s within 60s, treat as exhausted for 15m.
	agStrikeMu            sync.Mutex
	agStrikes             = make(map[string][]time.Time) // key = connectionID|model -> 429 timestamps
	agStrikeBlocks        = make(map[string]time.Time)   // key -> blockUntil (15m strike block)
	agStrikeWindow        = 60 * time.Second
	agStrikeThreshold     = 3
	agStrikeBlockDuration = 15 * time.Minute
)
var (
	agWeeklyMu    sync.RWMutex
	agWeeklyCache = make(map[string]map[string]AntigravityWeeklyQuota) // cacheKey -> weekly quotas
	agWeeklyTTL   = 3 * time.Minute
	agWeeklyAt    = make(map[string]time.Time)
)

func applyActiveStrikeBlocks(connectionID string, quotas map[string]AntigravityModelQuota) map[string]AntigravityModelQuota {
	now := time.Now().UTC()
	agStrikeMu.Lock()
	defer agStrikeMu.Unlock()
	for key, blockUntil := range agStrikeBlocks {
		if !strings.HasPrefix(key, connectionID+"|") {
			continue
		}
		if blockUntil.After(now) {
			model := strings.TrimPrefix(key, connectionID+"|")
			quotas[model] = AntigravityModelQuota{
				RemainingPercentage: 0,
				ResetAt:             blockUntil,
			}
		} else {
			delete(agStrikeBlocks, key)
			delete(agStrikes, key)
		}
	}
	return quotas
}

// ClearAntigravityQuotaCache resets the in-memory cache (primarily for unit tests).
func ClearAntigravityQuotaCache() {
	agQuotaMu.Lock()
	defer agQuotaMu.Unlock()
	agQuotaCache = make(map[string]map[string]AntigravityModelQuota)
	agLastRefreshAt = make(map[string]time.Time)

	agRosterMu.Lock()
	agRosterCache = make(map[string]map[string]struct{})
	agRosterMu.Unlock()
	agRosterMissMu.Lock()
	agRosterMissBlocked = make(map[string]time.Time)
	agRosterMissMu.Unlock()

	agWeeklyMu.Lock()
	agWeeklyCache = make(map[string]map[string]AntigravityWeeklyQuota)
	agWeeklyAt = make(map[string]time.Time)
	agWeeklyMu.Unlock()
}

// BlockAntigravityModelUntil caches an exhausted model quota in memory until resetAt.
func BlockAntigravityModelUntil(connectionID, model string, resetAt time.Time) {
	if connectionID == "" || model == "" || resetAt.IsZero() {
		return
	}
	checkModels := []string{model}
	if canonical, exists := translator.AntigravityModelSynonyms[model]; exists && canonical != model {
		checkModels = append(checkModels, canonical)
	}
	if lockKey := canonicalLockModel("antigravity", model); lockKey != "" && lockKey != model {
		checkModels = append(checkModels, lockKey)
	}

	agQuotaMu.Lock()
	defer agQuotaMu.Unlock()
	if _, ok := agQuotaCache[connectionID]; !ok {
		agQuotaCache[connectionID] = make(map[string]AntigravityModelQuota)
	}
	for _, m := range checkModels {
		agQuotaCache[connectionID][m] = AntigravityModelQuota{
			RemainingPercentage: 0,
			ResetAt:             resetAt,
		}
	}
	shortConn := shortConnID(connectionID)
	log.Warn("ag_quota", "model locked until reset", "connection", shortConn, "model", model, "resetAt", resetAt.Format(time.RFC3339))
}

// IsAntigravityModelServed reports whether the account's roster lists model.
// Absence is false only when the roster is known; an unknown roster (never
// refreshed) lets the request through so a fresh account is not blanked by
// a missing discovery.
func IsAntigravityModelServed(connectionID, model string) bool {
	agRosterMu.RLock()
	defer agRosterMu.RUnlock()
	roster, ok := agRosterCache[connectionID]
	if !ok || len(roster) == 0 {
		return true
	}
	if _, ok := roster[model]; ok {
		return true
	}
	if canonical, exists := translator.AntigravityModelSynonyms[model]; exists {
		if _, ok := roster[canonical]; ok {
			return true
		}
	}
	return false
}

// NoteAntigravityModelNotFound parks a (connection, model) pair the upstream
// answered 404 for, which is the only evidence that the account truly does not
// serve it. See agRosterMissBlocked for why the roster alone is not enough.
func NoteAntigravityModelNotFound(connectionID, model string) {
	if connectionID == "" || model == "" || len(model) > agRosterMissMaxModelLen {
		return
	}
	key := connectionID + "|" + model
	now := time.Now().UTC()
	agRosterMissMu.Lock()
	if _, parked := agRosterMissBlocked[key]; !parked && len(agRosterMissBlocked) >= agRosterMissMaxEntries {
		sweepAgRosterMissLocked(now)
		if len(agRosterMissBlocked) >= agRosterMissMaxEntries {
			// Fail open: parking is an optimisation, and a full map must never
			// be the reason a request is refused.
			agRosterMissMu.Unlock()
			log.Warn("ag_quota", "model 404 not parked: table full", "connection", shortConnID(connectionID), "model", model)
			return
		}
	}
	agRosterMissBlocked[key] = now.Add(agRosterMissBlockTTL)
	agRosterMissMu.Unlock()
	log.Warn("ag_quota", "upstream does not serve model", "connection", shortConnID(connectionID), "model", model)
}

func sweepAgRosterMissLocked(now time.Time) {
	for key, until := range agRosterMissBlocked {
		if !until.After(now) {
			delete(agRosterMissBlocked, key)
		}
	}
}

// antigravityModelNotServed reports whether the upstream has already answered
// 404 for this (connection, model) pair within the block window.
func antigravityModelNotServed(connectionID, model string) bool {
	agRosterMissMu.RLock()
	until, ok := agRosterMissBlocked[connectionID+"|"+model]
	agRosterMissMu.RUnlock()
	if !ok {
		return false
	}
	if until.After(time.Now().UTC()) {
		return true
	}
	agRosterMissMu.Lock()
	delete(agRosterMissBlocked, connectionID+"|"+model)
	agRosterMissMu.Unlock()
	return false
}

// IsAntigravityModelBlocked reports whether connectionID has an exhausted quota for model until resetAt.
func IsAntigravityModelBlocked(connectionID, model string) bool {
	if connectionID == "" || model == "" {
		return false
	}
	// A model the discovery RPC omits is not proof the account cannot serve it:
	// the roster is advisory and the upstream 404 is the only verdict. Block
	// only after one real attempt told us so.
	if !IsAntigravityModelServed(connectionID, model) && antigravityModelNotServed(connectionID, model) {
		return true
	}

	agQuotaMu.RLock()
	modelsMap, ok := agQuotaCache[connectionID]
	q, known := antigravityQuotaForModel(modelsMap, model)
	agQuotaMu.RUnlock()
	return ok && known && quotaEntryExhausted(q, time.Now().UTC())
}

// antigravityQuotaForModel resolves the quota that governs model: its own
// entry and tier aliases first, then the shared family session/weekly buckets.
// Any exhausted bucket wins over a healthy per-model reading; otherwise the
// most constrained reading is returned (upstream getAntigravityModelQuota).
// known is false when the map says nothing about the model.
func antigravityQuotaForModel(quotas map[string]AntigravityModelQuota, model string) (AntigravityModelQuota, bool) {
	if len(quotas) == 0 || model == "" {
		return AntigravityModelQuota{}, false
	}

	checkModels := []string{model}
	if canonical, exists := translator.AntigravityModelSynonyms[model]; exists && canonical != model {
		checkModels = append(checkModels, canonical)
	}
	if model == "gemini-4-argon" {
		checkModels = append(checkModels, "gemini-4-argon-high", "gemini-4-argon-medium")
	}
	if model == "gemini-4-carbon" {
		checkModels = append(checkModels, "gemini-4-carbon-high", "gemini-4-carbon-medium")
	}
	if model == "gemini-4-neon" {
		checkModels = append(checkModels, "gemini-4-neon-high", "gemini-4-neon-medium")
	}
	if model == "claude-sonnet-5-5-max" {
		checkModels = append(checkModels, "claude-sonnet-5-5-max")
	}
	if model == "claude-opus-5-5-max" {
		checkModels = append(checkModels, "claude-opus-5-5-max")
	}
	if model == "claude-sonnet-5-5" {
		checkModels = append(checkModels, "claude-sonnet-5-5-medium", "claude-sonnet-5-5-high")
	}
	if model == "claude-opus-5-5" {
		checkModels = append(checkModels, "claude-opus-5-5-medium", "claude-opus-5-5-high")
	}

	candidates := make([]AntigravityModelQuota, 0, len(checkModels)+2)
	for _, m := range checkModels {
		if q, exists := quotas[m]; exists {
			candidates = append(candidates, q)
		}
	}
	candidates = append(candidates, antigravityFamilyQuotas(quotas, model)...)
	if len(candidates) == 0 {
		return AntigravityModelQuota{}, false
	}

	now := time.Now().UTC()
	best := candidates[0]
	bestExhausted := quotaEntryExhausted(best, now)
	for _, q := range candidates[1:] {
		exhausted := quotaEntryExhausted(q, now)
		// Any exhausted bucket wins; the latest reset keeps the lock honest.
		if exhausted && (!bestExhausted || q.ResetAt.After(best.ResetAt)) {
			best, bestExhausted = q, true
			continue
		}
		if !exhausted && !bestExhausted && q.RemainingPercentage < best.RemainingPercentage {
			best = q
		}
	}
	return best, true
}

// antigravityFamilyQuotas returns the shared session/weekly buckets for the
// model's family. Argon falls back to the Gemini buckets on Ultra plans, where
// no separate Argon summary exists (upstream decolua/9router#8a833631).
func antigravityFamilyQuotas(quotas map[string]AntigravityModelQuota, model string) []AntigravityModelQuota {
	var keys []string
	switch {
	case strings.Contains(model, "argon"):
		keys = []string{"gemini_argon_weekly", "argon_weekly", "gemini_argon_session", "argon_session"}
		hasArgonSummary := lo.SomeBy(keys, func(k string) bool { _, ok := quotas[k]; return ok })
		if !hasArgonSummary {
			keys = []string{"gemini_weekly", "gemini_session"}
		}
	case strings.HasPrefix(model, "gemini-"):
		keys = []string{"gemini_weekly", "gemini_session"}
	case strings.HasPrefix(model, "claude-") || strings.HasPrefix(model, "gpt-"):
		keys = []string{"claude_gpt_weekly", "claude_gpt_session"}
	}
	out := make([]AntigravityModelQuota, 0, len(keys))
	for _, k := range keys {
		if q, ok := quotas[k]; ok {
			out = append(out, q)
		}
	}
	return out
}

func quotaEntryExhausted(q AntigravityModelQuota, now time.Time) bool {
	return q.RemainingPercentage <= 0 && !q.ResetAt.IsZero() && q.ResetAt.After(now)
}
