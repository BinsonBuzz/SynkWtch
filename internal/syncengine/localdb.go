package syncengine

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/the-shepherds/silo-watchprovider-hubspoke/internal/siloclient"
)

type localMediaRow struct {
	ContentID string
	IDs       siloclient.ExternalIDs
}

type persistedState struct {
	RemoteWatches map[string]siloclient.WatchRecord `json:"remote_watches"`
	CheckedLocal  map[string]int64                  `json:"checked_local"`
}

func stateFilePath(configKey string) string {
	base := strings.TrimSpace(os.Getenv("SILO_PLUGIN_CACHE_DIR"))
	if base == "" {
		base = "/config/silo/plugins"
	}
	dir := filepath.Join(base, "data")
	_ = os.MkdirAll(dir, 0755)
	return filepath.Join(dir, "synkwtch_state_"+configKey[:16]+".json")
}

func loadPersistedState(path string) (map[string]siloclient.WatchRecord, map[string]int64) {
	rw := make(map[string]siloclient.WatchRecord)
	cl := make(map[string]int64)
	raw, err := os.ReadFile(path)
	if err != nil {
		return rw, cl
	}
	var st persistedState
	if err := json.Unmarshal(raw, &st); err == nil {
		if st.RemoteWatches != nil {
			rw = st.RemoteWatches
		}
		if st.CheckedLocal != nil {
			cl = st.CheckedLocal
		}
	}
	return rw, cl
}

func savePersistedState(path string, rw map[string]siloclient.WatchRecord, cl map[string]int64) {
	st := persistedState{
		RemoteWatches: rw,
		CheckedLocal:  cl,
	}
	raw, err := json.Marshal(st)
	if err != nil {
		return
	}
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, raw, 0644); err == nil {
		_ = os.Rename(tmp, path)
	}
}

func fetchLocalCatalogRows(ctx context.Context) ([]localMediaRow, bool) {
	psqlPath, err := exec.LookPath("psql")
	if err != nil {
		return nil, false
	}

	qCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()

	sql := "SELECT content_id, 'movie', replace(replace(coalesce(title, ''), E'\\t', ' '), E'\\n', ' '), coalesce(year, 0), coalesce(tmdb_id, ''), coalesce(tvdb_id, ''), coalesce(imdb_id, ''), '', 0, '', '', '', 0, 0 FROM media_items WHERE type = 'movie' AND status = 'matched' UNION ALL SELECT e.content_id, 'episode', replace(replace(coalesce(e.title, ''), E'\\t', ' '), E'\\n', ' '), 0, coalesce(e.tmdb_id, ''), coalesce(e.tvdb_id, ''), coalesce(e.imdb_id, ''), replace(replace(coalesce(s.title, ''), E'\\t', ' '), E'\\n', ' '), coalesce(s.year, 0), coalesce(s.tmdb_id, ''), coalesce(s.tvdb_id, ''), coalesce(s.imdb_id, ''), coalesce(e.season_number, 0), coalesce(e.episode_number, 0) FROM episodes e JOIN media_items s ON s.content_id = e.series_id WHERE s.status = 'matched';"

	dbUser := strings.TrimSpace(os.Getenv("PGUSER"))
	if dbUser == "" {
		dbUser = "silo"
	}
	dbName := strings.TrimSpace(os.Getenv("PGDATABASE"))
	if dbName == "" {
		dbName = "silo"
	}

	args := []string{"-U", dbUser, "-d", dbName, "-t", "-A", "-F", "\t"}
	if h := strings.TrimSpace(os.Getenv("PGHOST")); h != "" {
		args = append(args, "-h", h)
	}
	if p := strings.TrimSpace(os.Getenv("PGPORT")); p != "" {
		args = append(args, "-p", p)
	}
	args = append(args, "-c", sql)

	cmd := exec.CommandContext(qCtx, psqlPath, args...)
	var out bytes.Buffer
	cmd.Stdout = &out
	if err := cmd.Run(); err != nil {
		return nil, false
	}

	lines := strings.Split(out.String(), "\n")
	rows := make([]localMediaRow, 0, len(lines))
	for _, line := range lines {
		if line == "" {
			continue
		}
		cols := strings.Split(line, "\t")
		if len(cols) < 14 {
			continue
		}
		yr, _ := strconv.Atoi(cols[3])
		sYr, _ := strconv.Atoi(cols[8])
		season, _ := strconv.Atoi(cols[12])
		ep, _ := strconv.Atoi(cols[13])

		rows = append(rows, localMediaRow{
			ContentID: cols[0],
			IDs: siloclient.ExternalIDs{
				MediaType:     cols[1],
				Title:         cols[2],
				Year:          yr,
				TMDB:          cols[4],
				TVDB:          cols[5],
				IMDB:          cols[6],
				SeriesTitle:   cols[7],
				SeriesYear:    sYr,
				SeriesTMDB:    cols[9],
				SeriesTVDB:    cols[10],
				SeriesIMDB:    cols[11],
				SeasonNumber:  season,
				EpisodeNumber: ep,
			},
		})
	}
	return rows, true
}
