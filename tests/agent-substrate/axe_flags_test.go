package process

import "strconv"

// axeFlags maps the tracker policies a test sets away from their defaults
// onto axed's flags; the defaults are left to axed's own. A concurrency cap
// is --max-processes: axed evicts finished records to make room, so only
// running processes can fill it.
func axeFlags(cfg TrackerConfig) []string {
	var flags []string
	if cfg.DefaultProcessTimeout > 0 && cfg.DefaultProcessTimeout != DefaultProcessTimeout {
		flags = append(flags, "--default-timeout", cfg.DefaultProcessTimeout.String())
	}
	if cfg.MaxConcurrentProcesses > 0 && cfg.MaxConcurrentProcesses != DefaultMaxConcurrentProcesses {
		flags = append(flags, "--max-processes", strconv.Itoa(cfg.MaxConcurrentProcesses))
	}
	return flags
}
