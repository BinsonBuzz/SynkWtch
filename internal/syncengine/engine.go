package syncengine

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/the-shepherds/silo-watchprovider-hubspoke/internal/config"
	"github.com/the-shepherds/silo-watchprovider-hubspoke/internal/siloclient"
)

const (
	negativeCacheTTL = 60 * time.Minute
	maxSeenEvents    = 4096
	outboundDebounce = 4 * time.Second
)

type ledgerEntry struct {
	Watched     bool
	PositionSec float64
	WatchedAt   time.Time
	UpdatedAt   time.Time
	PushedAt    time.Time
	OriginPeer  string
}

type debounceSlot struct {
	rec           siloclient.WatchRecord
	excludePeerID string
	timer         *time.Timer
}

type Engine struct {
	mu            sync.Mutex
	topology      *config.Topology
	clients       map[string]*siloclient.Client
	entries       map[string]ledgerEntry
	peerIDCache   map[string]string
	missingItems  map[string]time.Time
	missingSeries map[string]time.Time
	seenEvents    map[string]time.Time
	remoteWatches map[string]siloclient.WatchRecord
	checkedLocal  map[string]int64
	pendingPush   map[string]*debounceSlot
	dirtyState    bool

	statePath string
}

var (
	registryMu sync.Mutex
	registry   = make(map[string]*Engine)
)

func ForConfig(rawURLs, rawKeys, rawProfiles string) (*Engine, error) {
	sum := sha256.Sum256([]byte(strings.TrimSpace(rawURLs) + "\x00" + strings.TrimSpace(rawKeys) + "\x00" + strings.TrimSpace(rawProfiles)))
	key := hex.EncodeToString(sum[:])

	registryMu.Lock()
	defer registryMu.Unlock()

	if eng, ok := registry[key]; ok {
		return eng, nil
	}

	topo, err := config.ParseFromForm(rawURLs, rawKeys, rawProfiles)
	if err != nil {
		return nil, err
	}

	clients := make(map[string]*siloclient.Client, len(topo.Peers))
	for _, p := range topo.Peers {
		clients[p.ID] = siloclient.New(p.BaseURL, p.APIKey, p.ProfileID)
	}

	sPath := stateFilePath(key)
	rw, cl := loadPersistedState(sPath)
	eng := &Engine{
		statePath:     sPath,
		remoteWatches: rw,
		checkedLocal:  cl,
		topology:      topo,
		clients:       clients,
		entries:       make(map[string]ledgerEntry),
		peerIDCache:   make(map[string]string),
		missingItems:  make(map[string]time.Time),
		missingSeries: make(map[string]time.Time),
		seenEvents:    make(map[string]time.Time),
		pendingPush:   make(map[string]*debounceSlot),
	}
	for k, rec := range rw {
		eng.recordLocked(k, rec, "persisted")
	}
	registry[key] = eng
	return eng, nil
}

func (e *Engine) Role() config.Role    { return e.topology.Role }
func (e *Engine) Peers() []config.Peer { return e.topology.Peers }

func seriesGroupKey(ids siloclient.ExternalIDs) string {
	if ids.MediaType != "episode" {
		return ""
	}
	switch {
	case ids.SeriesTMDB != "":
		return "series:tmdb:" + ids.SeriesTMDB
	case ids.SeriesTVDB != "":
		return "series:tvdb:" + ids.SeriesTVDB
	case ids.SeriesIMDB != "":
		return "series:imdb:" + ids.SeriesIMDB
	case ids.SeriesTitle != "":
		return fmt.Sprintf("series:title:%s:%d", strings.ToLower(strings.TrimSpace(ids.SeriesTitle)), ids.SeriesYear)
	default:
		return ""
	}
}

func CanonicalKey(ids siloclient.ExternalIDs) string {
	if ids.MediaType == "episode" {
		idPart := ""
		switch {
		case ids.SeriesTMDB != "":
			idPart = "tmdb:" + ids.SeriesTMDB
		case ids.SeriesTVDB != "":
			idPart = "tvdb:" + ids.SeriesTVDB
		case ids.SeriesIMDB != "":
			idPart = "imdb:" + ids.SeriesIMDB
		case ids.TMDB != "":
			idPart = "tmdb:" + ids.TMDB
		case ids.TVDB != "":
			idPart = "tvdb:" + ids.TVDB
		case ids.IMDB != "":
			idPart = "imdb:" + ids.IMDB
		default:
			st := ids.SeriesTitle
			if st == "" {
				st = ids.Title
			}
			idPart = fmt.Sprintf("title:%s:%d", st, ids.SeriesYear)
		}
		return fmt.Sprintf("ep:%s:s%02de%02d", idPart, ids.SeasonNumber, ids.EpisodeNumber)
	}

	idPart := ""
	switch {
	case ids.TMDB != "":
		idPart = "tmdb:" + ids.TMDB
	case ids.TVDB != "":
		idPart = "tvdb:" + ids.TVDB
	case ids.IMDB != "":
		idPart = "imdb:" + ids.IMDB
	default:
		idPart = fmt.Sprintf("title:%s:%d", ids.Title, ids.Year)
	}
	return "mov:" + idPart
}

func (e *Engine) markSeenLocked(eventID string, now time.Time) {
	if eventID == "" {
		return
	}
	e.seenEvents[eventID] = now
	if len(e.seenEvents) > maxSeenEvents {
		cutoff := now.Add(-24 * time.Hour)
		for k, ts := range e.seenEvents {
			if ts.Before(cutoff) {
				delete(e.seenEvents, k)
			}
		}
		if len(e.seenEvents) > maxSeenEvents {
			for k := range e.seenEvents {
				delete(e.seenEvents, k)
				if len(e.seenEvents) <= maxSeenEvents/2 {
					break
				}
			}
		}
	}
}

func (e *Engine) FlushState() {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.dirtyState {
		savePersistedState(e.statePath, e.remoteWatches, e.checkedLocal)
		e.dirtyState = false
	}
}

func (e *Engine) scheduleFanOut(key string, rec siloclient.WatchRecord, excludePeerID string) {
	e.mu.Lock()
	defer e.mu.Unlock()

	if slot, exists := e.pendingPush[key]; exists && slot.timer != nil {
		slot.timer.Stop()
	}

	slot := &debounceSlot{
		rec:           rec,
		excludePeerID: excludePeerID,
	}
	slot.timer = time.AfterFunc(outboundDebounce, func() {
		e.mu.Lock()
		cur, ok := e.pendingPush[key]
		if !ok || cur != slot {
			e.mu.Unlock()
			return
		}
		delete(e.pendingPush, key)
		e.mu.Unlock()

		ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
		defer cancel()
		_, _, _ = e.fanOutNow(ctx, slot.rec, slot.excludePeerID)
	})
	e.pendingPush[key] = slot
}

func (e *Engine) ApplyLocalEvent(ctx context.Context, eventID string, rec siloclient.WatchRecord) (bool, string, error) {
	now := time.Now().UTC()
	if rec.UpdatedAt.IsZero() {
		rec.UpdatedAt = now
	}

	e.mu.Lock()
	if eventID != "" {
		if _, dup := e.seenEvents[eventID]; dup {
			e.mu.Unlock()
			return false, "dup_event", nil
		}
	}

	key := CanonicalKey(rec.IDs)
	if !e.shouldApplyLocked(key, rec, "local") {
		e.markSeenLocked(eventID, now)
		e.mu.Unlock()
		return false, "echo_suppressed", nil
	}
	e.mu.Unlock()

	pushedCount, detail, fanErr := e.fanOutNow(ctx, rec, "local")
	if fanErr != nil {
		return false, detail, fanErr
	}

	rec.PushedAt = now
	e.mu.Lock()
	e.recordLocked(key, rec, "local")
	e.remoteWatches[key] = rec
	if rec.LocalItemID != "" {
		e.checkedLocal[rec.LocalItemID] = now.Unix()
	}
	e.markSeenLocked(eventID, now)
	e.dirtyState = true
	e.mu.Unlock()

	return pushedCount > 0, detail, nil
}

func (e *Engine) PullAndRelay(ctx context.Context, since time.Time, wantWatched, wantProgress bool) ([]siloclient.WatchRecord, time.Time, error) {
	var collected []siloclient.WatchRecord
	newest := since
	var lastErr error

	emittedKeys := make(map[string]struct{})
	e.mu.Lock()
	effectiveSince := since
	if len(e.remoteWatches) == 0 {
		effectiveSince = time.Time{}
	}
	e.mu.Unlock()

	for _, peer := range e.topology.Peers {
		client := e.clients[peer.ID]
		maxPages := 20
		if effectiveSince.IsZero() {
			maxPages = 0
		}
		recs, err := client.FetchRecentHistory(ctx, effectiveSince, maxPages)
		if err != nil {
			lastErr = err
			continue
		}

		seenOnPeer := make(map[string]siloclient.WatchRecord, len(recs))
		for _, rec := range recs {
			if rec.UpdatedAt.After(newest) {
				newest = rec.UpdatedAt
			}
			key := CanonicalKey(rec.IDs)
			seenOnPeer[key] = rec

			e.mu.Lock()
			prevRec, hadPrev := e.remoteWatches[key]
			if !hadPrev || !rec.UpdatedAt.Before(prevRec.UpdatedAt) {
				e.remoteWatches[key] = rec
				e.dirtyState = true
			}
			okApply := e.shouldApplyLocked(key, rec, peer.ID)
			if okApply {
				e.recordLocked(key, rec, peer.ID)
			}
			e.mu.Unlock()

			if !okApply {
				continue
			}

			if !rec.Watched && rec.PositionSec <= 0 {
				if hadPrev && prevRec.Watched {
					unwatchedRec := siloclient.WatchRecord{
						LocalItemID:     rec.LocalItemID,
						IDs:             rec.IDs,
						Watched:         false,
						ExplicitUnwatch: true,
						PositionSec:     0,
						UpdatedAt:       rec.UpdatedAt,
					}
					if _, dup := emittedKeys[key]; !dup {
						emittedKeys[key] = struct{}{}
						collected = append(collected, unwatchedRec)
					}
					if e.topology.Role == config.RoleHub {
						e.scheduleFanOut(key, unwatchedRec, peer.ID)
					}
				}
				continue
			}

			if rec.Watched && !wantWatched {
				continue
			}
			if !rec.Watched && (!wantProgress || rec.PositionSec <= 0) {
				continue
			}
			if _, dup := emittedKeys[key]; !dup {
				emittedKeys[key] = struct{}{}
				collected = append(collected, rec)
			}
			if e.topology.Role == config.RoleHub {
				e.scheduleFanOut(key, rec, peer.ID)
			}
		}

		if effectiveSince.IsZero() {
			e.mu.Lock()
			for k, prevRec := range e.remoteWatches {
				if !prevRec.Watched {
					continue
				}
				if peerRec, ok := seenOnPeer[k]; !ok || (!peerRec.Watched && peerRec.PositionSec <= 0) {
					now := time.Now().UTC()
					unwatchedRec := siloclient.WatchRecord{
						LocalItemID:     prevRec.LocalItemID,
						IDs:             prevRec.IDs,
						Watched:         false,
						ExplicitUnwatch: true,
						PositionSec:     0,
						UpdatedAt:       now,
					}
					e.remoteWatches[k] = unwatchedRec
					e.recordLocked(k, unwatchedRec, peer.ID)
					e.dirtyState = true
					if _, dup := emittedKeys[k]; !dup {
						emittedKeys[k] = struct{}{}
						collected = append(collected, unwatchedRec)
					}
				}
			}
			e.mu.Unlock()
		}
	}

	if localRows, ok := fetchLocalCatalogRows(ctx); ok && len(localRows) > 0 {
		nowUnix := time.Now().UTC().Unix()
		e.mu.Lock()
		for _, row := range localRows {
			if _, seen := e.checkedLocal[row.ContentID]; seen {
				continue
			}
			e.checkedLocal[row.ContentID] = nowUnix
			e.dirtyState = true
			key := CanonicalKey(row.IDs)
			if _, dup := emittedKeys[key]; dup {
				continue
			}
			remRec, found := e.remoteWatches[key]
			if !found || (remRec.Watched && !wantWatched) || (!remRec.Watched && (!wantProgress || remRec.PositionSec <= 0)) {
				continue
			}
			emittedRec := remRec
			emittedRec.LocalItemID = row.ContentID
			emittedKeys[key] = struct{}{}
			collected = append(collected, emittedRec)
		}
		e.mu.Unlock()
	}

	e.FlushState()

	if newest.IsZero() {
		newest = time.Now().UTC()
	}
	if len(collected) == 0 && lastErr != nil {
		return nil, since, lastErr
	}
	return collected, newest, nil
}

func (e *Engine) fanOutNow(ctx context.Context, rec siloclient.WatchRecord, excludePeerID string) (int, string, error) {
	key := CanonicalKey(rec.IDs)
	pushed := 0
	var transientErr error
	var lastDetail string

	for _, peer := range e.topology.Peers {
		if peer.ID == excludePeerID {
			continue
		}
		client := e.clients[peer.ID]
		targetID, err := e.resolveCachedPeerItemID(ctx, peer.ID, client, key, rec.IDs)
		if err != nil {
			lastDetail = "resolve:" + err.Error()
			if !errors.Is(err, siloclient.ErrNotFoundOnPeer) && transientErr == nil {
				transientErr = err
			}
			continue
		}
		if err := client.PushWatchState(ctx, targetID, rec); err != nil {
			lastDetail = "push(" + targetID + "):" + err.Error()
			if transientErr == nil {
				transientErr = err
			}
			continue
		}
		lastDetail = "pushed:" + targetID
		pushed++
	}
	return pushed, lastDetail, transientErr
}

func (e *Engine) resolveCachedPeerItemID(ctx context.Context, peerID string, client *siloclient.Client, canonicalKey string, ids siloclient.ExternalIDs) (string, error) {
	now := time.Now()
	cacheKey := peerID + "|" + canonicalKey
	sKey := seriesGroupKey(ids)
	seriesCacheKey := ""
	if sKey != "" {
		seriesCacheKey = peerID + "|" + sKey
	}

	e.mu.Lock()
	if cached, ok := e.peerIDCache[cacheKey]; ok && cached != "" {
		e.mu.Unlock()
		return cached, nil
	}
	if seriesCacheKey != "" {
		if exp, ok := e.missingSeries[seriesCacheKey]; ok {
			if now.Before(exp) {
				e.mu.Unlock()
				return "", siloclient.ErrNotFoundOnPeer
			}
			delete(e.missingSeries, seriesCacheKey)
		}
	}
	if exp, ok := e.missingItems[cacheKey]; ok {
		if now.Before(exp) {
			e.mu.Unlock()
			return "", siloclient.ErrNotFoundOnPeer
		}
		delete(e.missingItems, cacheKey)
	}
	e.mu.Unlock()

	resolved, err := client.ResolveTargetItemID(ctx, ids)
	if err != nil {
		if errors.Is(err, siloclient.ErrNotFoundOnPeer) && ctx.Err() == nil {
			e.mu.Lock()
			e.missingItems[cacheKey] = time.Now().Add(negativeCacheTTL)
			if seriesCacheKey != "" && errors.Is(err, siloclient.ErrSeriesNotFoundOnPeer) {
				e.missingSeries[seriesCacheKey] = time.Now().Add(negativeCacheTTL)
			}
			e.mu.Unlock()
		}
		return "", err
	}

	e.mu.Lock()
	e.peerIDCache[cacheKey] = resolved
	if seriesCacheKey != "" {
		delete(e.missingSeries, seriesCacheKey)
	}
	e.mu.Unlock()
	return resolved, nil
}

func (e *Engine) shouldApplyLocked(key string, incoming siloclient.WatchRecord, sourcePeer string) bool {
	prev, exists := e.entries[key]
	if !exists {
		return true
	}
	if prev.Watched && incoming.Watched {
		if prev.WatchedAt.Sub(incoming.WatchedAt).Abs() <= 2*time.Minute {
			return false
		}
		if sourcePeer != "local" {
			if !prev.PushedAt.IsZero() && incoming.WatchedAt.Sub(prev.PushedAt).Abs() <= 5*time.Minute {
				return false
			}
			if (prev.OriginPeer == "local" || prev.OriginPeer == "persisted") && incoming.WatchedAt.Sub(prev.UpdatedAt).Abs() <= 5*time.Minute {
				return false
			}
		}
		return incoming.WatchedAt.After(prev.WatchedAt)
	}
	if prev.Watched == incoming.Watched && !incoming.Watched && prev.PositionSec == incoming.PositionSec && incoming.UpdatedAt.Sub(prev.UpdatedAt).Abs() <= 5*time.Second {
		return false
	}
	if prev.OriginPeer == sourcePeer && incoming.UpdatedAt.Sub(prev.UpdatedAt).Abs() <= 5*time.Second {
		return false
	}
	return !incoming.UpdatedAt.Before(prev.UpdatedAt)
}

func (e *Engine) recordLocked(key string, rec siloclient.WatchRecord, origin string) {
	e.entries[key] = ledgerEntry{
		Watched:     rec.Watched,
		PositionSec: rec.PositionSec,
		WatchedAt:   rec.WatchedAt.UTC(),
		UpdatedAt:   rec.UpdatedAt.UTC(),
		PushedAt:    rec.PushedAt.UTC(),
		OriginPeer:  origin,
	}
}
