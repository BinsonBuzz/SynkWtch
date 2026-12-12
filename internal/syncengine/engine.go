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

const negativeCacheTTL = 10 * time.Minute

type ledgerEntry struct {
	Watched     bool
	PositionSec float64
	WatchedAt   time.Time
	UpdatedAt   time.Time
	OriginPeer  string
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

	eng := &Engine{
		topology:      topo,
		clients:       clients,
		entries:       make(map[string]ledgerEntry),
		peerIDCache:   make(map[string]string),
		missingItems:  make(map[string]time.Time),
		missingSeries: make(map[string]time.Time),
		seenEvents:    make(map[string]time.Time),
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
	case ids.TMDB != "":
		return "series:tmdb:" + ids.TMDB
	case ids.TVDB != "":
		return "series:tvdb:" + ids.TVDB
	case ids.IMDB != "":
		return "series:imdb:" + ids.IMDB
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

func (e *Engine) ApplyLocalEvent(ctx context.Context, eventID string, rec siloclient.WatchRecord) (bool, string, error) {
	e.mu.Lock()
	if eventID != "" {
		if _, dup := e.seenEvents[eventID]; dup {
			e.mu.Unlock()
			return false, "dup_event", nil
		}
	}

	key := CanonicalKey(rec.IDs)
	if !e.shouldApplyLocked(key, rec, "local") {
		if eventID != "" {
			e.seenEvents[eventID] = time.Now().UTC()
		}
		e.mu.Unlock()
		return false, "echo_suppressed", nil
	}
	e.recordLocked(key, rec, "local")
	e.mu.Unlock()

	pushedCount, detail, fanErr := e.fanOut(ctx, rec, "local")
	if fanErr != nil {
		return false, detail, fanErr
	}

	if eventID != "" {
		e.mu.Lock()
		e.seenEvents[eventID] = time.Now().UTC()
		e.mu.Unlock()
	}
	return pushedCount > 0, detail, nil
}

func (e *Engine) PullAndRelay(ctx context.Context, since time.Time, wantWatched, wantProgress bool) ([]siloclient.WatchRecord, time.Time, error) {
	var collected []siloclient.WatchRecord
	newest := since
	var lastErr error

	for _, peer := range e.topology.Peers {
		client := e.clients[peer.ID]
		recs, err := client.FetchRecentHistory(ctx, since, 5)
		if err != nil {
			lastErr = err
			continue
		}

		for _, rec := range recs {
			if rec.Watched && !wantWatched {
				continue
			}
			if !rec.Watched && (!wantProgress || rec.PositionSec <= 0) {
				continue
			}
			if rec.UpdatedAt.After(newest) {
				newest = rec.UpdatedAt
			}
			key := CanonicalKey(rec.IDs)

			e.mu.Lock()
			if !e.shouldApplyLocked(key, rec, peer.ID) {
				e.mu.Unlock()
				continue
			}
			e.recordLocked(key, rec, peer.ID)
			e.mu.Unlock()

			collected = append(collected, rec)

			if e.topology.Role == config.RoleHub {
				_, _, _ = e.fanOut(ctx, rec, peer.ID)
			}
		}
	}

	if newest.IsZero() {
		newest = time.Now().UTC()
	}
	if len(collected) == 0 && lastErr != nil {
		return nil, since, lastErr
	}
	return collected, newest, nil
}

func (e *Engine) fanOut(ctx context.Context, rec siloclient.WatchRecord, excludePeerID string) (int, string, error) {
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
			if seriesCacheKey != "" {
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
	if prev.Watched != incoming.Watched {
		return !incoming.UpdatedAt.Before(prev.UpdatedAt)
	}
	if prev.OriginPeer == sourcePeer && incoming.UpdatedAt.Sub(prev.UpdatedAt).Abs() <= 5*time.Second {
		return false
	}
	if prev.Watched && incoming.Watched && prev.WatchedAt.Truncate(time.Second).Equal(incoming.WatchedAt.Truncate(time.Second)) {
		return false
	}
	return incoming.UpdatedAt.After(prev.UpdatedAt)
}

func (e *Engine) recordLocked(key string, rec siloclient.WatchRecord, origin string) {
	e.entries[key] = ledgerEntry{
		Watched:     rec.Watched,
		PositionSec: rec.PositionSec,
		WatchedAt:   rec.WatchedAt.UTC(),
		UpdatedAt:   rec.UpdatedAt.UTC(),
		OriginPeer:  origin,
	}
}
