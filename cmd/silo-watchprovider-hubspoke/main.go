package main

import (
	"context"
	_ "embed"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	pluginv1 "github.com/Silo-Server/silo-plugin-sdk/pkg/pluginproto/silo/plugin/v1"
	sdkruntime "github.com/Silo-Server/silo-plugin-sdk/pkg/pluginsdk/runtime"

	"github.com/the-shepherds/silo-watchprovider-hubspoke/internal/config"
	"github.com/the-shepherds/silo-watchprovider-hubspoke/internal/siloclient"
	"github.com/the-shepherds/silo-watchprovider-hubspoke/internal/syncengine"
)

//go:embed manifest.json
var manifestJSON []byte

type watchSyncServer struct {
	pluginv1.UnimplementedWatchSyncProviderServer
}

const diagLogPath = "/tmp/synkwtch.log"
const maxDiagLogBytes = 5 * 1024 * 1024

func writeDiag(line string) {
	if info, err := os.Stat(diagLogPath); err == nil && info.Size() > maxDiagLogBytes {
		_ = os.Rename(diagLogPath, diagLogPath+".1")
	}
	if f, err := os.OpenFile(diagLogPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0644); err == nil {
		fmt.Fprintf(f, "%s %s\n", time.Now().UTC().Format(time.RFC3339), line)
		_ = f.Close()
	}
}

func extractConfigField(cfg *pluginv1.WatchSyncProviderConfig, key string) string {
	if cfg == nil {
		return ""
	}
	raw := strings.TrimSpace(cfg.GetValues()[key+"."+key])
	if raw == "" {
		raw = strings.TrimSpace(cfg.GetValues()[key])
	}
	if raw == "" {
		raw = strings.TrimSpace(cfg.GetSecretValues()[key+"."+key])
	}
	if raw == "" {
		raw = strings.TrimSpace(cfg.GetSecretValues()[key])
	}
	if strings.HasPrefix(raw, "{") {
		var obj map[string]any
		if err := json.Unmarshal([]byte(raw), &obj); err == nil {
			if inner, ok := obj[key].(string); ok {
				return strings.TrimSpace(inner)
			}
		}
	}
	return raw
}

func (s *watchSyncServer) ExchangeAPIKey(ctx context.Context, req *pluginv1.WatchSyncExchangeAPIKeyRequest) (*pluginv1.WatchSyncCredentialResponse, error) {
	rawURLs := extractConfigField(req.GetProviderConfig(), "server_urls")
	rawProfiles := extractConfigField(req.GetProviderConfig(), "target_profiles")
	rawKeys := strings.TrimSpace(req.GetApiKey())

	topo, err := config.ParseFromForm(rawURLs, rawKeys, rawProfiles)
	if err != nil {
		return &pluginv1.WatchSyncCredentialResponse{
			Fault: &pluginv1.WatchSyncFault{
				Code:        pluginv1.WatchSyncFaultCode_WATCH_SYNC_FAULT_CODE_PERMANENT,
				SafeMessage: err.Error(),
			},
		}, nil
	}

	resolvedUUIDs := make([]string, 0, len(topo.Peers))
	resolvedLabels := make([]string, 0, len(topo.Peers))

	for _, p := range topo.Peers {
		c := siloclient.New(p.BaseURL, p.APIKey, "")
		prof, err := c.ResolveProfile(ctx, p.ProfileID)
		if err != nil {
			return &pluginv1.WatchSyncCredentialResponse{
				Fault: &pluginv1.WatchSyncFault{
					Code:        pluginv1.WatchSyncFaultCode_WATCH_SYNC_FAULT_CODE_PERMANENT,
					SafeMessage: err.Error(),
				},
			}, nil
		}
		if err := c.Validate(ctx); err != nil {
			return &pluginv1.WatchSyncCredentialResponse{
				Fault: &pluginv1.WatchSyncFault{
					Code:        pluginv1.WatchSyncFaultCode_WATCH_SYNC_FAULT_CODE_PERMANENT,
					SafeMessage: err.Error(),
				},
			}, nil
		}
		resolvedUUIDs = append(resolvedUUIDs, prof.ID)
		resolvedLabels = append(resolvedLabels, prof.Name)
	}

	persistedProfiles := strings.Join(resolvedUUIDs, "\n")
	label := fmt.Sprintf("Silo %s (%s)", strings.ToUpper(string(topo.Role)), strings.Join(resolvedLabels, ", "))
	writeDiag(fmt.Sprintf("ExchangeAPIKey ok role=%s peers=%d url_len=%d key_len=%d prof_len=%d", topo.Role, len(topo.Peers), len(rawURLs), len(rawKeys), len(persistedProfiles)))

	return &pluginv1.WatchSyncCredentialResponse{
		Credentials: &pluginv1.WatchSyncCredentials{
			AccessToken: rawKeys,
			TokenType:   "Bearer",
			SecretAttributes: map[string]string{
				"api_keys":        rawKeys,
				"server_urls":     rawURLs,
				"target_profiles": persistedProfiles,
			},
		},
		Account: &pluginv1.WatchSyncAccount{
			ExternalSubject: fmt.Sprintf("silo-%s-%s", topo.Role, strings.Join(resolvedUUIDs, "_")),
			Username:        strings.Join(resolvedLabels, ", "),
			DisplayName:     label,
		},
	}, nil
}

func resolveConfigFromContext(ctxMsg *pluginv1.WatchSyncAuthenticatedContext) (string, string, string) {
	creds := ctxMsg.GetCredentials()
	rawKeys := strings.TrimSpace(creds.GetAccessToken())
	if rawKeys == "" {
		rawKeys = strings.TrimSpace(creds.GetSecretAttributes()["api_keys"])
	}
	if rawKeys == "" {
		rawKeys = extractConfigField(ctxMsg.GetProviderConfig(), "api_keys")
	}

	rawURLs := strings.TrimSpace(creds.GetSecretAttributes()["server_urls"])
	if rawURLs == "" {
		rawURLs = extractConfigField(ctxMsg.GetProviderConfig(), "server_urls")
	}
	rawProfiles := strings.TrimSpace(creds.GetSecretAttributes()["target_profiles"])
	if rawProfiles == "" {
		rawProfiles = extractConfigField(ctxMsg.GetProviderConfig(), "target_profiles")
	}
	return rawURLs, rawKeys, rawProfiles
}

func (s *watchSyncServer) GetAccount(ctx context.Context, req *pluginv1.WatchSyncGetAccountRequest) (*pluginv1.WatchSyncGetAccountResponse, error) {
	rawURLs, rawKeys, rawProfiles := resolveConfigFromContext(req.GetContext())
	topo, err := config.ParseFromForm(rawURLs, rawKeys, rawProfiles)
	if err != nil {
		return &pluginv1.WatchSyncGetAccountResponse{
			Fault: &pluginv1.WatchSyncFault{
				Code:        pluginv1.WatchSyncFaultCode_WATCH_SYNC_FAULT_CODE_PERMANENT,
				SafeMessage: err.Error(),
			},
		}, nil
	}

	resolvedUUIDs := make([]string, 0, len(topo.Peers))
	resolvedLabels := make([]string, 0, len(topo.Peers))
	for _, p := range topo.Peers {
		c := siloclient.New(p.BaseURL, p.APIKey, p.ProfileID)
		prof, err := c.ResolveProfile(ctx, p.ProfileID)
		if err != nil {
			return &pluginv1.WatchSyncGetAccountResponse{
				Fault: &pluginv1.WatchSyncFault{
					Code:        pluginv1.WatchSyncFaultCode_WATCH_SYNC_FAULT_CODE_PERMANENT,
					SafeMessage: err.Error(),
				},
			}, nil
		}
		if err := c.Validate(ctx); err != nil {
			return &pluginv1.WatchSyncGetAccountResponse{
				Fault: &pluginv1.WatchSyncFault{
					Code:        pluginv1.WatchSyncFaultCode_WATCH_SYNC_FAULT_CODE_TEMPORARY,
					SafeMessage: err.Error(),
				},
			}, nil
		}
		resolvedUUIDs = append(resolvedUUIDs, prof.ID)
		resolvedLabels = append(resolvedLabels, prof.Name)
	}

	return &pluginv1.WatchSyncGetAccountResponse{
		Account: &pluginv1.WatchSyncAccount{
			ExternalSubject: fmt.Sprintf("silo-%s-%s", topo.Role, strings.Join(resolvedUUIDs, "_")),
			Username:        strings.Join(resolvedLabels, ", "),
			DisplayName:     fmt.Sprintf("Silo %s (%s)", strings.ToUpper(string(topo.Role)), strings.Join(resolvedLabels, ", ")),
		},
	}, nil
}

func (s *watchSyncServer) ApplyEvents(ctx context.Context, req *pluginv1.WatchSyncApplyEventsRequest) (*pluginv1.WatchSyncApplyEventsResponse, error) {
	rawURLs, rawKeys, rawProfiles := resolveConfigFromContext(req.GetContext())
	writeDiag(fmt.Sprintf("ApplyEvents start events=%d url_len=%d key_len=%d prof_len=%d", len(req.GetEvents()), len(rawURLs), len(rawKeys), len(rawProfiles)))

	eng, err := syncengine.ForConfig(rawURLs, rawKeys, rawProfiles)
	if err != nil {
		writeDiag("ApplyEvents config_err=" + err.Error())
		return &pluginv1.WatchSyncApplyEventsResponse{
			Fault: &pluginv1.WatchSyncFault{
				Code:        pluginv1.WatchSyncFaultCode_WATCH_SYNC_FAULT_CODE_PERMANENT,
				SafeMessage: err.Error(),
			},
		}, nil
	}

	syncProgress := true
	if v, ok := req.GetContext().GetConnectionSettings()["sync_progress"]; ok && v == "false" {
		syncProgress = false
	}

	rawEvents := req.GetEvents()
	latestIdxByKey := make(map[string]int, len(rawEvents))
	keyByIdx := make([]string, len(rawEvents))
	recByIdx := make([]siloclient.WatchRecord, len(rawEvents))
	supportedByIdx := make([]bool, len(rawEvents))

	for i, ev := range rawEvents {
		rec, supported := eventToWatchRecord(ev, syncProgress)
		recByIdx[i] = rec
		supportedByIdx[i] = supported
		if supported {
			k := syncengine.CanonicalKey(rec.IDs)
			keyByIdx[i] = k
			if prevIdx, exists := latestIdxByKey[k]; exists && !rec.UpdatedAt.Before(recByIdx[prevIdx].UpdatedAt) {
				latestIdxByKey[k] = i
			} else if !exists {
				latestIdxByKey[k] = i
			}
		}
	}

	batchDeadline := time.Now().Add(30 * time.Second)
	results := make([]*pluginv1.WatchSyncApplyResult, 0, len(rawEvents))
	for i, ev := range rawEvents {
		if i > 0 && (time.Now().After(batchDeadline) || ctx.Err() != nil) {
			writeDiag(fmt.Sprintf("ApplyEvents budget_yield processed=%d remaining=%d", i, len(rawEvents)-i))
			for _, rem := range rawEvents[i:] {
				results = append(results, &pluginv1.WatchSyncApplyResult{
					EventId: rem.GetEventId(),
					Status:  pluginv1.WatchSyncApplyStatus_WATCH_SYNC_APPLY_STATUS_RETRY,
					Fault: &pluginv1.WatchSyncFault{
						Code:        pluginv1.WatchSyncFaultCode_WATCH_SYNC_FAULT_CODE_TEMPORARY,
						SafeMessage: "Deferred remaining batch items to next cycle.",
					},
				})
			}
			break
		}

		if !supportedByIdx[i] {
			results = append(results, &pluginv1.WatchSyncApplyResult{
				EventId: ev.GetEventId(),
				Status:  pluginv1.WatchSyncApplyStatus_WATCH_SYNC_APPLY_STATUS_NO_CHANGE,
			})
			continue
		}

		if latestIdxByKey[keyByIdx[i]] != i {
			results = append(results, &pluginv1.WatchSyncApplyResult{
				EventId: ev.GetEventId(),
				Status:  pluginv1.WatchSyncApplyStatus_WATCH_SYNC_APPLY_STATUS_NO_CHANGE,
			})
			continue
		}

		rec := recByIdx[i]
		applied, detail, applyErr := eng.ApplyLocalEvent(ctx, ev.GetEventId(), rec)
		writeDiag(fmt.Sprintf("ApplyEvents item=%s key=%s op=%s applied=%v detail=%s err=%v", rec.LocalItemID, keyByIdx[i], ev.GetOperation().String(), applied, detail, applyErr))
		if applyErr != nil {
			results = append(results, &pluginv1.WatchSyncApplyResult{
				EventId: ev.GetEventId(),
				Status:  pluginv1.WatchSyncApplyStatus_WATCH_SYNC_APPLY_STATUS_RETRY,
				Fault: &pluginv1.WatchSyncFault{
					Code:        pluginv1.WatchSyncFaultCode_WATCH_SYNC_FAULT_CODE_TEMPORARY,
					SafeMessage: "Temporary failure syncing event to peer.",
				},
			})
			continue
		}

		status := pluginv1.WatchSyncApplyStatus_WATCH_SYNC_APPLY_STATUS_NO_CHANGE
		if applied {
			status = pluginv1.WatchSyncApplyStatus_WATCH_SYNC_APPLY_STATUS_APPLIED
		}
		results = append(results, &pluginv1.WatchSyncApplyResult{
			EventId: ev.GetEventId(),
			Status:  status,
		})
	}

	eng.FlushState()
	return &pluginv1.WatchSyncApplyEventsResponse{Results: results}, nil
}

func (s *watchSyncServer) ListRemoteState(ctx context.Context, req *pluginv1.WatchSyncListRemoteStateRequest) (*pluginv1.WatchSyncListRemoteStateResponse, error) {
	rawURLs, rawKeys, rawProfiles := resolveConfigFromContext(req.GetContext())
	eng, err := syncengine.ForConfig(rawURLs, rawKeys, rawProfiles)
	if err != nil {
		return &pluginv1.WatchSyncListRemoteStateResponse{
			Fault: &pluginv1.WatchSyncFault{
				Code:        pluginv1.WatchSyncFaultCode_WATCH_SYNC_FAULT_CODE_PERMANENT,
				SafeMessage: err.Error(),
			},
		}, nil
	}

	var since time.Time
	if cur := strings.TrimSpace(req.GetCursor()); cur != "" {
		if parsed, parseErr := time.Parse(time.RFC3339Nano, cur); parseErr == nil {
			since = parsed.UTC()
		}
	}

	wantWatched, wantProgress := requestedStateKinds(req.GetStateKinds())
	if v, ok := req.GetContext().GetConnectionSettings()["sync_progress"]; ok && v == "false" {
		wantProgress = false
	}

	recs, newest, pullErr := eng.PullAndRelay(ctx, since, wantWatched, wantProgress)
	if pullErr != nil {
		return &pluginv1.WatchSyncListRemoteStateResponse{
			Fault: &pluginv1.WatchSyncFault{
				Code:        pluginv1.WatchSyncFaultCode_WATCH_SYNC_FAULT_CODE_TEMPORARY,
				SafeMessage: "Unable to pull history: " + pullErr.Error(),
			},
		}, nil
	}

	var items []*pluginv1.WatchSyncRemoteState
	for _, rec := range recs {
		state := watchRecordToRemoteState(rec, wantWatched, wantProgress)
		if state != nil {
			items = append(items, state)
		}
	}

	return &pluginv1.WatchSyncListRemoteStateResponse{
		Items:            items,
		NextCursor:       newest.UTC().Format(time.RFC3339Nano),
		CompleteSnapshot: false,
	}, nil
}

func eventToWatchRecord(ev *pluginv1.WatchSyncEvent, syncProgress bool) (siloclient.WatchRecord, bool) {
	m := ev.GetMedia()
	if m == nil {
		return siloclient.WatchRecord{}, false
	}
	ext := m.GetExternalIds()
	seriesExt := m.GetSeriesExternalIds()

	_, _, _, _, parsedSTMD, parsedSTVD, parsedSIMD, parsedS, parsedE := siloclient.ParseMediaItemID(m.GetMediaItemId())

	season := int(m.GetSeasonNumber())
	if season == 0 && parsedS > 0 {
		season = parsedS
	}
	episode := int(m.GetEpisodeNumber())
	if episode == 0 && parsedE > 0 {
		episode = parsedE
	}

	ids := siloclient.ExternalIDs{
		Title:         m.GetTitle(),
		Year:          int(m.GetYear()),
		SeriesTitle:   m.GetSeriesTitle(),
		SeriesYear:    int(m.GetSeriesYear()),
		SeasonNumber:  season,
		EpisodeNumber: episode,
		TMDB:          ext["tmdb"],
		TVDB:          ext["tvdb"],
		IMDB:          ext["imdb"],
		SeriesTMDB:    firstNonEmpty(seriesExt["tmdb"], parsedSTMD),
		SeriesTVDB:    firstNonEmpty(seriesExt["tvdb"], parsedSTVD),
		SeriesIMDB:    firstNonEmpty(seriesExt["imdb"], parsedSIMD),
	}

	switch m.GetMediaType() {
	case pluginv1.WatchSyncMediaType_WATCH_SYNC_MEDIA_TYPE_MOVIE:
		ids.MediaType = "movie"
	case pluginv1.WatchSyncMediaType_WATCH_SYNC_MEDIA_TYPE_EPISODE:
		ids.MediaType = "episode"
	case pluginv1.WatchSyncMediaType_WATCH_SYNC_MEDIA_TYPE_SERIES:
		ids.MediaType = "series"
	default:
		return siloclient.WatchRecord{}, false
	}

	ts := time.Now().UTC()
	if ev.GetOccurredAt() != nil {
		ts = ev.GetOccurredAt().AsTime().UTC()
	}

	rec := siloclient.WatchRecord{
		LocalItemID: m.GetMediaItemId(),
		IDs:         ids,
		PositionSec: ev.GetPositionSeconds(),
		DurationSec: ev.GetDurationSeconds(),
		UpdatedAt:   ts,
	}

	switch ev.GetOperation() {
	case pluginv1.WatchSyncOperation_WATCH_SYNC_OPERATION_MARK_WATCHED:
		rec.Watched = true
		rec.WatchedAt = ts
		return rec, true
	case pluginv1.WatchSyncOperation_WATCH_SYNC_OPERATION_MARK_UNWATCHED:
		rec.Watched = false
		rec.ExplicitUnwatch = true
		rec.PositionSec = 0
		return rec, true
	case pluginv1.WatchSyncOperation_WATCH_SYNC_OPERATION_SCROBBLE_START,
		pluginv1.WatchSyncOperation_WATCH_SYNC_OPERATION_SCROBBLE_PAUSE,
		pluginv1.WatchSyncOperation_WATCH_SYNC_OPERATION_SCROBBLE_STOP:
		if ev.GetCompleted() {
			rec.Watched = true
			rec.WatchedAt = ts
			return rec, true
		}
		if !syncProgress || rec.PositionSec <= 0 {
			return siloclient.WatchRecord{}, false
		}
		rec.Watched = false
		return rec, true
	default:
		return siloclient.WatchRecord{}, false
	}
}

func watchRecordToRemoteState(rec siloclient.WatchRecord, wantWatched, wantProgress bool) *pluginv1.WatchSyncRemoteState {
	ext := make(map[string]string)
	if rec.IDs.TMDB != "" {
		ext["tmdb"] = rec.IDs.TMDB
	}
	if rec.IDs.TVDB != "" {
		ext["tvdb"] = rec.IDs.TVDB
	}
	if rec.IDs.IMDB != "" {
		ext["imdb"] = rec.IDs.IMDB
	}

	seriesExt := make(map[string]string)
	if rec.IDs.SeriesTMDB != "" {
		seriesExt["tmdb"] = rec.IDs.SeriesTMDB
	}
	if rec.IDs.SeriesTVDB != "" {
		seriesExt["tvdb"] = rec.IDs.SeriesTVDB
	}
	if rec.IDs.SeriesIMDB != "" {
		seriesExt["imdb"] = rec.IDs.SeriesIMDB
	}
	if rec.IDs.MediaType == "episode" {
		if len(ext) == 0 && (len(seriesExt) == 0 || rec.IDs.SeasonNumber <= 0 || rec.IDs.EpisodeNumber <= 0) {
			return nil
		}
	} else {
		seriesExt = nil
		if len(ext) == 0 {
			return nil
		}
	}

	mtype := pluginv1.WatchSyncMediaType_WATCH_SYNC_MEDIA_TYPE_MOVIE
	if rec.IDs.MediaType == "episode" {
		mtype = pluginv1.WatchSyncMediaType_WATCH_SYNC_MEDIA_TYPE_EPISODE
	}
	media := &pluginv1.WatchSyncMedia{
		MediaItemId:       rec.LocalItemID,
		MediaType:         mtype,
		Title:             rec.IDs.Title,
		Year:              int32(rec.IDs.Year),
		ExternalIds:       ext,
		SeriesTitle:       rec.IDs.SeriesTitle,
		SeriesYear:        int32(rec.IDs.SeriesYear),
		SeriesExternalIds: seriesExt,
		SeasonNumber:      int32(rec.IDs.SeasonNumber),
		EpisodeNumber:     int32(rec.IDs.EpisodeNumber),
	}

	itemKey := syncengine.CanonicalKey(rec.IDs)

	if rec.Watched && wantWatched {
		ts := rec.WatchedAt
		if ts.IsZero() {
			ts = rec.UpdatedAt
		}
		return &pluginv1.WatchSyncRemoteState{
			ProviderItemKey: itemKey,
			Media:           media,
			Watched: &pluginv1.WatchSyncRemoteWatchedState{
				PlayCount:     1,
				LastWatchedAt: timestamppb.New(ts),
			},
		}
	}
	if !rec.Watched && rec.PositionSec > 0 && wantProgress {
		pct := 0.0
		if rec.DurationSec > 0 {
			pct = (rec.PositionSec / rec.DurationSec) * 100.0
			if pct >= 100.0 {
				pct = 99.0
			}
		}
		if pct <= 0 {
			return nil
		}
		ts := rec.UpdatedAt
		if ts.IsZero() {
			ts = time.Now().UTC()
		}
		return &pluginv1.WatchSyncRemoteState{
			ProviderItemKey: itemKey,
			Media:           media,
			Progress: &pluginv1.WatchSyncRemoteProgressState{
				ProgressPercent: pct,
				PausedAt:        timestamppb.New(ts),
			},
		}
	}
	return nil
}

func requestedStateKinds(kinds []pluginv1.WatchSyncRemoteStateKind) (bool, bool) {
	if len(kinds) == 0 {
		return true, true
	}
	var w, p bool
	for _, k := range kinds {
		switch k {
		case pluginv1.WatchSyncRemoteStateKind_WATCH_SYNC_REMOTE_STATE_KIND_WATCHED:
			w = true
		case pluginv1.WatchSyncRemoteStateKind_WATCH_SYNC_REMOTE_STATE_KIND_PROGRESS:
			p = true
		}
	}
	return w, p
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if strings.TrimSpace(v) != "" {
			return strings.TrimSpace(v)
		}
	}
	return ""
}

func main() {
	sdkruntime.ServeManifest(manifestJSON, "0.4.1", sdkruntime.CapabilityServers{
		WatchSyncProvider: &watchSyncServer{},
	})
}
