package backend

// PlacementRule assigns new blobs up to MaxSize bytes to Backend. Rules are
// evaluated in order; MaxSize <= 0 means "no limit", so a catch-all rule
// belongs last.
type PlacementRule struct {
	MaxSize int64
	Backend string
}

type PlacementConfig struct {
	Rules   []PlacementRule
	Default string // used if no rule matches (should not happen with a proper catch-all rule)
}

// Choose picks which configured backend a new blob of the given size should
// be written to. It's a pure function over config - no knowledge of any
// specific caller/namespace, per the handler's "core knows only bytes" rule.
func Choose(size int64, cfg PlacementConfig) string {
	for _, r := range cfg.Rules {
		if r.MaxSize <= 0 || size <= r.MaxSize {
			return r.Backend
		}
	}
	return cfg.Default
}
