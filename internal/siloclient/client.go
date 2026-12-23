package siloclient

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"
)

var (
	ErrNotFoundOnPeer       = errors.New("not found on peer")
	ErrSeriesNotFoundOnPeer = errors.New("series not found on peer")
)

type Profile struct {
	ID        string `json:"id"`
	Name      string `json:"name"`
	IsPrimary bool   `json:"is_primary"`
}

type ExternalIDs struct {
	MediaType     string
	Title         string
	Year          int
	SeriesTitle   string
	SeriesYear    int
	SeasonNumber  int
	EpisodeNumber int
	TMDB          string
	TVDB          string
	IMDB          string
	SeriesTMDB    string
	SeriesTVDB    string
	SeriesIMDB    string
}

type WatchRecord struct {
	LocalItemID     string
	IDs             ExternalIDs
	Watched         bool
	ExplicitUnwatch bool `json:"explicit_unwatch,omitempty"`
	PositionSec     float64
	DurationSec     float64
	WatchedAt       time.Time
	UpdatedAt       time.Time
	PushedAt        time.Time `json:"pushed_at,omitempty"`
}

type seasonCacheEntry struct {
	expiresAt time.Time
	found     bool
	episodes  map[int]string
}

type Client struct {
	baseURL    string
	apiKey     string
	httpClient *http.Client

	mu          sync.Mutex
	profileID   string
	nextReqTime time.Time
	seasonCache map[string]seasonCacheEntry
}

func New(baseURL, apiKey, profileID string) *Client {
	cleanBase := strings.TrimRight(strings.TrimSpace(baseURL), "/")
	return &Client{
		baseURL:     cleanBase,
		apiKey:      strings.TrimSpace(apiKey),
		profileID:   strings.TrimSpace(profileID),
		seasonCache: make(map[string]seasonCacheEntry),
		httpClient: &http.Client{
			Timeout: 30 * time.Second,
			CheckRedirect: func(req *http.Request, via []*http.Request) error {
				if len(via) > 0 && via[0].URL.Scheme == "http" && req.URL.Scheme == "https" {
					return fmt.Errorf("refusing silent HTTP->HTTPS redirect from %s to %s; use https:// directly", via[0].URL.String(), req.URL.String())
				}
				if len(via) >= 5 {
					return errors.New("stopped after 5 redirects")
				}
				return nil
			},
		},
	}
}

func (c *Client) BaseURL() string { return c.baseURL }

func (c *Client) ListProfiles(ctx context.Context) ([]Profile, error) {
	var raw json.RawMessage
	code, err := c.doRaw(ctx, http.MethodGet, "/api/v2/profiles", "", nil, &raw)
	if err != nil {
		if code == http.StatusUnauthorized || code == http.StatusForbidden {
			return nil, fmt.Errorf("API key rejected by %s (HTTP %d)", c.baseURL, code)
		}
		return nil, fmt.Errorf("failed to fetch profiles from %s: %v", c.baseURL, err)
	}

	var list []Profile
	if err := json.Unmarshal(raw, &list); err != nil {
		var wrapped struct {
			Items    []Profile `json:"items"`
			Profiles []Profile `json:"profiles"`
		}
		if err2 := json.Unmarshal(raw, &wrapped); err2 == nil {
			if len(wrapped.Items) > 0 {
				list = wrapped.Items
			} else {
				list = wrapped.Profiles
			}
		}
	}
	if len(list) == 0 {
		return nil, fmt.Errorf("no profiles returned by %s", c.baseURL)
	}
	return list, nil
}

func (c *Client) ResolveProfile(ctx context.Context, selector string) (Profile, error) {
	profiles, err := c.ListProfiles(ctx)
	if err != nil {
		return Profile{}, err
	}

	sel := strings.TrimSpace(selector)
	if sel == "" {
		var names []string
		for _, p := range profiles {
			label := p.Name
			if p.IsPrimary {
				label += " (default)"
			}
			names = append(names, label)
		}
		return Profile{}, fmt.Errorf(
			"Connected to %s — Profiles: %s. Enter a profile name above and click Connect.",
			c.baseURL, strings.Join(names, ", "),
		)
	}

	for _, p := range profiles {
		if strings.EqualFold(strings.TrimSpace(p.ID), sel) || strings.EqualFold(strings.TrimSpace(p.Name), sel) {
			c.mu.Lock()
			c.profileID = p.ID
			c.mu.Unlock()
			return p, nil
		}
	}

	return Profile{}, fmt.Errorf("Profile %q not found on %s", sel, c.baseURL)
}

func (c *Client) ensureProfileID(ctx context.Context) (string, error) {
	c.mu.Lock()
	if c.profileID != "" {
		id := c.profileID
		c.mu.Unlock()
		return id, nil
	}
	c.mu.Unlock()

	profiles, err := c.ListProfiles(ctx)
	if err != nil {
		return "", err
	}
	chosen := ""
	for _, p := range profiles {
		if p.IsPrimary && p.ID != "" {
			chosen = p.ID
			break
		}
	}
	if chosen == "" && len(profiles) > 0 {
		chosen = profiles[0].ID
	}
	c.mu.Lock()
	c.profileID = chosen
	c.mu.Unlock()
	return chosen, nil
}

func (c *Client) do(ctx context.Context, method, path string, body any, out any) (int, error) {
	pid, err := c.ensureProfileID(ctx)
	if err != nil {
		return 0, err
	}
	return c.doRaw(ctx, method, path, pid, body, out)
}

func (c *Client) pace(ctx context.Context) error {
	c.mu.Lock()
	now := time.Now()
	wait := time.Until(c.nextReqTime)
	if wait <= 0 {
		c.nextReqTime = now.Add(75 * time.Millisecond)
		c.mu.Unlock()
		return nil
	}
	c.nextReqTime = c.nextReqTime.Add(75 * time.Millisecond)
	c.mu.Unlock()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(wait):
		return nil
	}
}

func isRetryableStatus(code int) bool {
	switch code {
	case http.StatusTooManyRequests, http.StatusBadGateway, http.StatusServiceUnavailable, http.StatusGatewayTimeout:
		return true
	default:
		return false
	}
}

func (c *Client) doRaw(ctx context.Context, method, path, profileID string, body any, out any) (int, error) {
	if strings.TrimSpace(c.apiKey) == "" {
		return 0, fmt.Errorf("missing API key in SynkWtch credentials for %s", c.baseURL)
	}

	var payload []byte
	if body != nil {
		raw, err := json.Marshal(body)
		if err != nil {
			return 0, err
		}
		payload = raw
	}

	var resp *http.Response
	var err error
	fullURL := c.baseURL + path

	for attempt := 0; attempt < 4; attempt++ {
		if err := c.pace(ctx); err != nil {
			return 0, err
		}

		var bodyReader io.Reader
		if payload != nil {
			bodyReader = bytes.NewReader(payload)
		}

		req, reqErr := http.NewRequestWithContext(ctx, method, fullURL, bodyReader)
		if reqErr != nil {
			return 0, reqErr
		}
		req.Header.Set("Authorization", "Bearer "+c.apiKey)
		req.Header.Set("Accept", "application/json")
		if profileID != "" {
			req.Header.Set("X-Profile-Id", profileID)
		}
		if payload != nil {
			req.Header.Set("Content-Type", "application/json")
			req.GetBody = func() (io.ReadCloser, error) {
				return io.NopCloser(bytes.NewReader(payload)), nil
			}
		}

		resp, err = c.httpClient.Do(req)
		if err != nil {
			if attempt == 3 || ctx.Err() != nil {
				return 0, err
			}
			select {
			case <-ctx.Done():
				return 0, ctx.Err()
			case <-time.After(time.Duration(1+attempt) * time.Second):
			}
			continue
		}

		if !isRetryableStatus(resp.StatusCode) || attempt == 3 {
			break
		}

		waitSec := 1 + attempt
		if resp.StatusCode == http.StatusTooManyRequests {
			waitSec = 2
			if ra := strings.TrimSpace(resp.Header.Get("Retry-After")); ra != "" {
				if parsed, pErr := strconv.Atoi(ra); pErr == nil && parsed > 0 && parsed <= 30 {
					waitSec = parsed
				}
			}
		}
		resp.Body.Close()
		select {
		case <-ctx.Done():
			return 0, ctx.Err()
		case <-time.After(time.Duration(waitSec) * time.Second):
		}
	}
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()

	if resp.StatusCode == http.StatusNotFound {
		return resp.StatusCode, ErrNotFoundOnPeer
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		errBody, _ := io.ReadAll(io.LimitReader(resp.Body, 256))
		return resp.StatusCode, fmt.Errorf("HTTP %d from %s%s: %s", resp.StatusCode, c.baseURL, path, strings.TrimSpace(string(errBody)))
	}
	if out != nil && resp.StatusCode != http.StatusNoContent {
		return resp.StatusCode, json.NewDecoder(resp.Body).Decode(out)
	}
	return resp.StatusCode, nil
}

func (c *Client) Validate(ctx context.Context) error {
	if _, err := c.ensureProfileID(ctx); err != nil {
		return err
	}
	if code, err := c.do(ctx, http.MethodGet, "/api/v2/history?limit=1", nil, nil); err != nil {
		if code == http.StatusUnauthorized || code == http.StatusForbidden {
			return fmt.Errorf("API key lacks watch:read scope on %s", c.baseURL)
		}
		return fmt.Errorf("history check failed on %s: %v", c.baseURL, err)
	}
	return nil
}

func ParseMediaItemID(id string) (mtype, tmdb, tvdb, imdb, seriesTMDB, seriesTVDB, seriesIMDB string, season, episode int) {
	parts := strings.Split(strings.TrimSpace(id), "-")
	if len(parts) >= 5 && parts[0] == "episode" {
		mtype = "episode"
		fmt.Sscanf(parts[len(parts)-2], "%d", &season)
		fmt.Sscanf(parts[len(parts)-1], "%d", &episode)
		srcType := parts[1]
		val := strings.Join(parts[2:len(parts)-2], "-")
		switch srcType {
		case "tvdb":
			seriesTVDB = val
		case "tmdb":
			seriesTMDB = val
		case "imdb":
			seriesIMDB = val
		}
		return
	}
	if len(parts) >= 3 && (parts[0] == "movie" || parts[0] == "series") {
		mtype = parts[0]
		srcType := parts[1]
		val := strings.Join(parts[2:], "-")
		switch srcType {
		case "tvdb":
			tvdb = val
		case "tmdb":
			tmdb = val
		case "imdb":
			imdb = val
		}
		return
	}
	return
}

func (c *Client) FetchRecentHistory(ctx context.Context, since time.Time, maxPages int) ([]WatchRecord, error) {
	var records []WatchRecord
	seenIDs := make(map[string]struct{})

	cursor := ""
	for page := 0; maxPages <= 0 || page < maxPages; page++ {
		path := "/api/v2/progress?limit=100"
		if cursor != "" {
			path += "&cursor=" + url.QueryEscape(cursor)
		}

		var resp struct {
			Items []struct {
				MediaItemID string    `json:"media_item_id"`
				PositionSec float64   `json:"position_seconds"`
				DurationSec float64   `json:"duration_seconds"`
				Completed   bool      `json:"completed"`
				UpdatedAt   time.Time `json:"updated_at"`
			} `json:"items"`
			Page struct {
				NextCursor string `json:"next_cursor"`
				HasMore    bool   `json:"has_more"`
			} `json:"page"`
		}

		if _, err := c.do(ctx, http.MethodGet, path, nil, &resp); err != nil {
			return records, err
		}
		if len(resp.Items) == 0 {
			break
		}

		reachedCutoff := false
		for _, it := range resp.Items {
			if it.MediaItemID == "" {
				continue
			}
			ts := it.UpdatedAt.UTC()
			if !since.IsZero() && !ts.IsZero() && ts.Before(since) {
				reachedCutoff = true
				continue
			}
			seenIDs[it.MediaItemID] = struct{}{}
			records = append(records, c.buildRecordFromItemID(ctx, it.MediaItemID, it.Completed, it.PositionSec, it.DurationSec, ts, ts))
		}

		if reachedCutoff || !resp.Page.HasMore || resp.Page.NextCursor == "" {
			break
		}
		cursor = resp.Page.NextCursor
	}

	hCursor := ""
	for page := 0; maxPages <= 0 || page < maxPages; page++ {
		hPath := "/api/v2/history?limit=100"
		if hCursor != "" {
			hPath += "&cursor=" + url.QueryEscape(hCursor)
		}
		var histResp struct {
			Items []struct {
				Title string `json:"title"`
				Watch struct {
					MediaItemID string    `json:"media_item_id"`
					WatchedAt   time.Time `json:"watched_at"`
					DurationSec float64   `json:"duration_seconds"`
					Completed   bool      `json:"completed"`
				} `json:"watch"`
			} `json:"items"`
			Page struct {
				NextCursor string `json:"next_cursor"`
				HasMore    bool   `json:"has_more"`
			} `json:"page"`
		}
		if _, err := c.do(ctx, http.MethodGet, hPath, nil, &histResp); err != nil {
			break
		}
		if len(histResp.Items) == 0 {
			break
		}

		reachedCutoff := false
		for _, it := range histResp.Items {
			if it.Watch.MediaItemID == "" || !it.Watch.Completed {
				continue
			}
			ts := it.Watch.WatchedAt.UTC()
			if !since.IsZero() && !ts.IsZero() && ts.Before(since) {
				reachedCutoff = true
				continue
			}
			if _, exists := seenIDs[it.Watch.MediaItemID]; exists {
				continue
			}
			seenIDs[it.Watch.MediaItemID] = struct{}{}
			rec := c.buildRecordFromItemID(ctx, it.Watch.MediaItemID, true, 0, it.Watch.DurationSec, ts, ts)
			if rec.IDs.MediaType == "episode" && rec.IDs.SeriesTitle == "" {
				rec.IDs.SeriesTitle = it.Title
			} else if rec.IDs.Title == "" {
				rec.IDs.Title = it.Title
			}
			records = append(records, rec)
		}

		if reachedCutoff || !histResp.Page.HasMore || histResp.Page.NextCursor == "" {
			break
		}
		hCursor = histResp.Page.NextCursor
	}

	return records, nil
}

func (c *Client) buildRecordFromItemID(ctx context.Context, mediaItemID string, watched bool, posSec, durSec float64, watchedAt, updatedAt time.Time) WatchRecord {
	mtype, tmdb, tvdb, imdb, sTMDB, sTVDB, sIMDB, season, episode := ParseMediaItemID(mediaItemID)
	if tmdb == "" && tvdb == "" && imdb == "" && sTMDB == "" && sTVDB == "" && sIMDB == "" && mediaItemID != "" {
		tmdb, tvdb, imdb = c.LookupExternalIDs(ctx, mediaItemID)
	}
	if mtype == "" {
		if season > 0 || episode > 0 {
			mtype = "episode"
		} else {
			mtype = "movie"
		}
	}
	return WatchRecord{
		LocalItemID: mediaItemID,
		IDs: ExternalIDs{
			MediaType:     mtype,
			SeasonNumber:  season,
			EpisodeNumber: episode,
			TMDB:          tmdb,
			TVDB:          tvdb,
			IMDB:          imdb,
			SeriesTMDB:    sTMDB,
			SeriesTVDB:    sTVDB,
			SeriesIMDB:    sIMDB,
		},
		Watched:     watched,
		PositionSec: posSec,
		DurationSec: durSec,
		WatchedAt:   watchedAt.UTC(),
		UpdatedAt:   updatedAt.UTC(),
	}
}

func (c *Client) LookupExternalIDs(ctx context.Context, itemID string) (tmdb, tvdb, imdb string) {
	var item struct {
		TMDBID      string `json:"tmdb_id"`
		TVDBID      string `json:"tvdb_id"`
		IMDBID      string `json:"imdb_id"`
		ExternalIDs struct {
			TMDB string `json:"tmdb"`
			TVDB string `json:"tvdb"`
			IMDB string `json:"imdb"`
		} `json:"external_ids"`
	}
	if _, err := c.do(ctx, http.MethodGet, "/api/v2/catalog/items/"+url.PathEscape(itemID), nil, &item); err != nil {
		return "", "", ""
	}
	return firstNonEmpty(item.ExternalIDs.TMDB, item.TMDBID),
		firstNonEmpty(item.ExternalIDs.TVDB, item.TVDBID),
		firstNonEmpty(item.ExternalIDs.IMDB, item.IMDBID)
}

func idsConflict(a, b string) bool {
	return a != "" && b != "" && !strings.EqualFold(strings.TrimSpace(a), strings.TrimSpace(b))
}

func (c *Client) ResolveTargetItemID(ctx context.Context, ids ExternalIDs) (string, error) {
	if ids.MediaType == "episode" {
		sTVDB := ids.SeriesTVDB
		sTMDB := ids.SeriesTMDB
		sIMDB := ids.SeriesIMDB

		var candidates []string
		if sTVDB != "" && ids.SeasonNumber > 0 && ids.EpisodeNumber > 0 {
			candidates = append(candidates, fmt.Sprintf("episode-tvdb-%s-%d-%d", sTVDB, ids.SeasonNumber, ids.EpisodeNumber))
		}
		if sTMDB != "" && ids.SeasonNumber > 0 && ids.EpisodeNumber > 0 {
			candidates = append(candidates, fmt.Sprintf("episode-tmdb-%s-%d-%d", sTMDB, ids.SeasonNumber, ids.EpisodeNumber))
		}
		for _, cid := range candidates {
			if _, err := c.do(ctx, http.MethodGet, "/api/v2/catalog/items/"+url.PathEscape(cid), nil, nil); err == nil {
				return cid, nil
			}
		}

		seriesFound := false
		if ids.SeasonNumber > 0 && ids.EpisodeNumber > 0 {
			var seriesCandidates []string
			if sTVDB != "" {
				seriesCandidates = append(seriesCandidates, "series-tvdb-"+sTVDB)
			}
			if sTMDB != "" {
				seriesCandidates = append(seriesCandidates, "series-tmdb-"+sTMDB)
			}
			if sIMDB != "" {
				seriesCandidates = append(seriesCandidates, "series-imdb-"+sIMDB)
			}
			for _, sid := range seriesCandidates {
				if epID, ok := c.findEpisodeInSeries(ctx, sid, ids.SeasonNumber, ids.EpisodeNumber); epID != "" {
					return epID, nil
				} else if ok {
					seriesFound = true
				} else if _, err := c.do(ctx, http.MethodGet, "/api/v2/catalog/items/"+url.PathEscape(sid), nil, nil); err == nil {
					seriesFound = true
				}
			}
		}

		searchTitle := strings.TrimSpace(firstNonEmpty(ids.SeriesTitle, ids.Title))
		if searchTitle != "" {
			path := "/api/v2/catalog?q=" + url.QueryEscape(searchTitle) + "&limit=10"
			var res struct {
				Items []struct {
					ContentID string `json:"content_id"`
					ID        string `json:"id"`
					Type      string `json:"type"`
					Title     string `json:"title"`
					Year      int    `json:"year"`
					TMDBID    string `json:"tmdb_id"`
					TVDBID    string `json:"tvdb_id"`
					IMDBID    string `json:"imdb_id"`
				} `json:"items"`
			}
			if _, err := c.do(ctx, http.MethodGet, path, nil, &res); err == nil {
				for _, it := range res.Items {
					if it.Type != "series" {
						continue
					}
					id := firstNonEmpty(it.ContentID, it.ID)
					if id == "" {
						continue
					}
					_, pTMDB, pTVDB, pIMDB, _, _, _, _, _ := ParseMediaItemID(id)
					cTMDB := firstNonEmpty(it.TMDBID, pTMDB)
					cTVDB := firstNonEmpty(it.TVDBID, pTVDB)
					cIMDB := firstNonEmpty(it.IMDBID, pIMDB)
					if idsConflict(sTMDB, cTMDB) || idsConflict(sTVDB, cTVDB) || idsConflict(sIMDB, cIMDB) {
						continue
					}
					idMatch := (sTVDB != "" && cTVDB == sTVDB) || (sTMDB != "" && cTMDB == sTMDB) || (sIMDB != "" && cIMDB == sIMDB)
					yearOK := ids.SeriesYear > 0 && it.Year == ids.SeriesYear
					titleMatch := ids.SeriesTitle != "" && strings.EqualFold(strings.TrimSpace(it.Title), strings.TrimSpace(ids.SeriesTitle)) && yearOK
					if !idMatch && !titleMatch {
						continue
					}
					seriesFound = true
					if ids.SeasonNumber > 0 && ids.EpisodeNumber > 0 {
						if epID, _ := c.findEpisodeInSeries(ctx, id, ids.SeasonNumber, ids.EpisodeNumber); epID != "" {
							return epID, nil
						}
					}
				}
			}
		}

		if !seriesFound {
			return "", fmt.Errorf("%w: %w", ErrNotFoundOnPeer, ErrSeriesNotFoundOnPeer)
		}
		return "", ErrNotFoundOnPeer
	}

	prefix := "movie"
	if ids.MediaType == "series" {
		prefix = "series"
	}
	var candidates []string
	if ids.TMDB != "" {
		candidates = append(candidates, fmt.Sprintf("%s-tmdb-%s", prefix, ids.TMDB))
	}
	if ids.TVDB != "" {
		candidates = append(candidates, fmt.Sprintf("%s-tvdb-%s", prefix, ids.TVDB))
	}
	if ids.IMDB != "" {
		candidates = append(candidates, fmt.Sprintf("%s-imdb-%s", prefix, ids.IMDB))
	}
	for _, cid := range candidates {
		if _, err := c.do(ctx, http.MethodGet, "/api/v2/catalog/items/"+url.PathEscape(cid), nil, nil); err == nil {
			return cid, nil
		}
	}

	if q := strings.TrimSpace(ids.Title); q != "" {
		path := "/api/v2/catalog?q=" + url.QueryEscape(q) + "&limit=10"
		var res struct {
			Items []struct {
				ContentID string `json:"content_id"`
				ID        string `json:"id"`
				Type      string `json:"type"`
				Title     string `json:"title"`
				Year      int    `json:"year"`
				TMDBID    string `json:"tmdb_id"`
				TVDBID    string `json:"tvdb_id"`
				IMDBID    string `json:"imdb_id"`
			} `json:"items"`
		}
		if _, err := c.do(ctx, http.MethodGet, path, nil, &res); err == nil {
			for _, it := range res.Items {
				if it.Type != ids.MediaType {
					continue
				}
				id := firstNonEmpty(it.ContentID, it.ID)
				if id == "" {
					continue
				}
				_, pTMDB, pTVDB, pIMDB, _, _, _, _, _ := ParseMediaItemID(id)
				cTMDB := firstNonEmpty(it.TMDBID, pTMDB)
				cTVDB := firstNonEmpty(it.TVDBID, pTVDB)
				cIMDB := firstNonEmpty(it.IMDBID, pIMDB)
				if idsConflict(ids.TMDB, cTMDB) || idsConflict(ids.TVDB, cTVDB) || idsConflict(ids.IMDB, cIMDB) {
					continue
				}
				idMatch := (ids.TMDB != "" && cTMDB == ids.TMDB) || (ids.TVDB != "" && cTVDB == ids.TVDB) || (ids.IMDB != "" && cIMDB == ids.IMDB)
				yearOK := ids.Year > 0 && it.Year == ids.Year
				titleMatch := ids.Title != "" && strings.EqualFold(strings.TrimSpace(it.Title), strings.TrimSpace(ids.Title)) && yearOK
				if idMatch || titleMatch {
					return id, nil
				}
			}
		}
	}

	return "", ErrNotFoundOnPeer
}

func (c *Client) findEpisodeInSeries(ctx context.Context, seriesID string, season, episode int) (string, bool) {
	cacheKey := fmt.Sprintf("%s|s%d", seriesID, season)
	now := time.Now()
	c.mu.Lock()
	if entry, ok := c.seasonCache[cacheKey]; ok && now.Before(entry.expiresAt) {
		c.mu.Unlock()
		return entry.episodes[episode], entry.found
	}
	c.mu.Unlock()

	path := fmt.Sprintf("/api/v2/catalog/series/%s/seasons/%d/episodes", url.PathEscape(seriesID), season)
	var res struct {
		Items []struct {
			ContentID     string `json:"content_id"`
			ID            string `json:"id"`
			EpisodeNumber int    `json:"episode_number"`
		} `json:"items"`
	}
	if _, err := c.do(ctx, http.MethodGet, path, nil, &res); err != nil {
		if errors.Is(err, ErrNotFoundOnPeer) {
			c.mu.Lock()
			c.seasonCache[cacheKey] = seasonCacheEntry{expiresAt: time.Now().Add(10 * time.Minute), found: false}
			c.mu.Unlock()
		}
		return "", false
	}
	eps := make(map[int]string, len(res.Items))
	for _, ep := range res.Items {
		eps[ep.EpisodeNumber] = firstNonEmpty(ep.ContentID, ep.ID)
	}
	c.mu.Lock()
	c.seasonCache[cacheKey] = seasonCacheEntry{expiresAt: time.Now().Add(10 * time.Minute), found: true, episodes: eps}
	c.mu.Unlock()
	return eps[episode], true
}

func (c *Client) PushWatchState(ctx context.Context, targetItemID string, rec WatchRecord) error {
	escapedID := url.PathEscape(targetItemID)
	if rec.Watched {
		_, err := c.do(ctx, http.MethodPost, "/api/v2/watched/"+escapedID, nil, nil)
		return err
	}
	if rec.PositionSec > 0 {
		ts := rec.UpdatedAt
		if ts.IsZero() {
			ts = time.Now().UTC()
		}
		posMs := int64(rec.PositionSec * 1000)
		durMs := int64(rec.DurationSec * 1000)
		if durMs < 0 {
			durMs = 0
		}
		item := map[string]any{
			"media_item_id": targetItemID,
			"position_ms":   posMs,
			"duration_ms":   durMs,
			"updated_at":    ts.UTC().Format(time.RFC3339),
		}
		body := map[string]any{
			"items": []any{item},
		}
		_, err := c.do(ctx, http.MethodPost, "/api/v2/sync/progress", body, nil)
		return err
	}
	if rec.ExplicitUnwatch {
		_, err := c.do(ctx, http.MethodDelete, "/api/v2/watched/"+escapedID, nil, nil)
		return err
	}
	return nil
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if strings.TrimSpace(v) != "" {
			return strings.TrimSpace(v)
		}
	}
	return ""
}
