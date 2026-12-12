package config

import (
	"fmt"
	"net/url"
	"strings"
)

type Role string

const (
	RoleSpoke Role = "spoke"
	RoleHub   Role = "hub"
)

type Peer struct {
	ID        string
	BaseURL   string
	APIKey    string
	ProfileID string
}

type Topology struct {
	Role  Role
	Peers []Peer
}

func SplitList(raw string) []string {
	replacer := strings.NewReplacer("\r\n", "\n", ";", "\n", ",", "\n")
	var out []string
	for _, line := range strings.Split(replacer.Replace(raw), "\n") {
		line = strings.TrimSpace(line)
		if line != "" && !strings.HasPrefix(line, "#") {
			out = append(out, line)
		}
	}
	return out
}

func ParseFromForm(rawURLs, rawKeys, rawProfiles string) (*Topology, error) {
	rawURLs = strings.TrimSpace(rawURLs)
	rawKeys = strings.TrimSpace(rawKeys)
	rawProfiles = strings.TrimSpace(rawProfiles)

	var forcedRole Role
	for _, ptr := range []*string{&rawURLs, &rawKeys} {
		lower := strings.ToLower(*ptr)
		if strings.HasPrefix(lower, "hub:") {
			forcedRole = RoleHub
			*ptr = strings.TrimSpace((*ptr)[4:])
		} else if strings.HasPrefix(lower, "spoke:") {
			forcedRole = RoleSpoke
			*ptr = strings.TrimSpace((*ptr)[6:])
		}
	}

	urls := SplitList(rawURLs)
	keys := SplitList(rawKeys)
	profiles := SplitList(rawProfiles)

	if len(urls) == 0 && len(keys) > 0 && strings.Contains(keys[0], "|") {
		var peers []Peer
		for i, line := range keys {
			parts := strings.SplitN(line, "|", 2)
			if len(parts) != 2 {
				return nil, fmt.Errorf("invalid entry %q (expected URL|API_KEY)", line)
			}
			baseU, inlineProf := splitURLProfile(parts[0])
			prof := inlineProf
			if prof == "" && len(profiles) > 0 {
				if len(profiles) == 1 {
					prof = profiles[0]
				} else if i < len(profiles) {
					prof = profiles[i]
				}
			}
			peers = append(peers, Peer{
				ID:        baseU,
				BaseURL:   baseU,
				APIKey:    strings.TrimSpace(parts[1]),
				ProfileID: prof,
			})
		}
		return validateTopology(peers, forcedRole)
	}

	if len(urls) == 0 {
		return nil, fmt.Errorf("Silo Server URL required")
	}
	if len(keys) == 0 {
		return nil, fmt.Errorf("Silo API key required")
	}
	if len(urls) != len(keys) && len(keys) != 1 {
		return nil, fmt.Errorf("got %d server URL(s) but %d API key(s) — provide one API key per URL", len(urls), len(keys))
	}
	if len(profiles) > 1 && len(profiles) != len(urls) {
		return nil, fmt.Errorf("got %d server URL(s) but %d target profile(s) — provide one profile per URL", len(urls), len(profiles))
	}

	peers := make([]Peer, 0, len(urls))
	for i, rawU := range urls {
		baseU, inlineProf := splitURLProfile(rawU)
		k := keys[0]
		if len(keys) > 1 {
			k = keys[i]
		}
		prof := inlineProf
		if prof == "" && len(profiles) > 0 {
			if len(profiles) == 1 {
				prof = profiles[0]
			} else {
				prof = profiles[i]
			}
		}
		peers = append(peers, Peer{
			ID:        baseU,
			BaseURL:   baseU,
			APIKey:    k,
			ProfileID: prof,
		})
	}
	return validateTopology(peers, forcedRole)
}

func splitURLProfile(raw string) (string, string) {
	s := strings.TrimSpace(raw)
	if idx := strings.LastIndex(s, "@"); idx > strings.Index(s, "://")+3 {
		// Only treat @ as profile suffix when it appears after the host/port path boundary
		afterScheme := s[strings.Index(s, "://")+3:]
		if slashIdx := strings.Index(afterScheme, "/"); slashIdx != -1 {
			if atIdx := strings.LastIndex(afterScheme, "@"); atIdx > slashIdx {
				return strings.TrimRight(s[:strings.Index(s, "://")+3+atIdx], "/"), strings.TrimSpace(afterScheme[atIdx+1:])
			}
		}
	}
	return strings.TrimRight(s, "/"), ""
}

func validateTopology(peers []Peer, forcedRole Role) (*Topology, error) {
	seen := make(map[string]struct{}, len(peers))
	valid := make([]Peer, 0, len(peers))
	for _, p := range peers {
		u, err := url.Parse(p.BaseURL)
		if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
                        return nil, fmt.Errorf("URL %q: must start with http:// or https://", p.BaseURL)
		}
		if p.APIKey == "" {
			return nil, fmt.Errorf("missing API key for %s", p.BaseURL)
		}
		if _, dup := seen[p.BaseURL]; dup {
			continue
		}
		seen[p.BaseURL] = struct{}{}
		valid = append(valid, p)
	}
	if len(valid) == 0 {
		return nil, fmt.Errorf("no valid peers configured")
	}
	role := RoleSpoke
	if forcedRole != "" {
		role = forcedRole
	} else if len(valid) > 1 {
		role = RoleHub
	}
	return &Topology{Role: role, Peers: valid}, nil
}
