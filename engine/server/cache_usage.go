package server

import (
	"sync"
	"time"

	"github.com/dagger/dagger/core"
	"github.com/dagger/dagger/dagql"
)

// CacheRecencyWindow is a span of time before a measurement, used to report
// how recently local cache entries were used.
type CacheRecencyWindow struct {
	// Label names the window in metrics, e.g. "7d".
	Label    string
	Duration time.Duration
}

// CacheRecencyWindows are the windows the engine reports local cache use
// over, both for what the cache holds and for what GC pruned from it.
var CacheRecencyWindows = []CacheRecencyWindow{
	{Label: "1h", Duration: time.Hour},
	{Label: "1d", Duration: 24 * time.Hour},
	{Label: "7d", Duration: 7 * 24 * time.Hour},
	{Label: "30d", Duration: 30 * 24 * time.Hour},
}

// addUsedWithin adds sizeBytes to each window that age falls within.
func addUsedWithin(usedWithinBytes []int64, age time.Duration, sizeBytes int64) {
	for i, window := range CacheRecencyWindows {
		if age <= window.Duration {
			usedWithinBytes[i] += sizeBytes
		}
	}
}

// LocalCacheRecency is how recently the local cache's entries were used.
type LocalCacheRecency struct {
	// UsedWithinBytes[i] is the disk space of the entries used within
	// CacheRecencyWindows[i], counting the entries in use now.
	UsedWithinBytes []int64
	// ActivelyUsedBytes is the disk space of the entries in use now, which GC
	// cannot prune.
	ActivelyUsedBytes int64
	// OldestLastUse is when the least recently used entry not in use was last
	// used, or the time of the measurement if there is no such entry.
	OldestLastUse time.Time
}

// LocalCacheRecencyOf measures how recently the entries of set were used, as
// of now.
func LocalCacheRecencyOf(set *core.EngineCacheEntrySet, now time.Time) LocalCacheRecency {
	recency := LocalCacheRecency{
		UsedWithinBytes: make([]int64, len(CacheRecencyWindows)),
		OldestLastUse:   now,
	}
	if set == nil {
		return recency
	}
	for _, entry := range set.EntriesList {
		sizeBytes := int64(entry.DiskSpaceBytes)
		if entry.ActivelyUsed {
			recency.ActivelyUsedBytes += sizeBytes
			addUsedWithin(recency.UsedWithinBytes, 0, sizeBytes)
			continue
		}
		lastUse, ok := cacheEntryLastUse(int64(entry.MostRecentUseTimeUnixNano), int64(entry.CreatedTimeUnixNano))
		if !ok {
			continue
		}
		if lastUse.Before(recency.OldestLastUse) {
			recency.OldestLastUse = lastUse
		}
		addUsedWithin(recency.UsedWithinBytes, now.Sub(lastUse), sizeBytes)
	}
	return recency
}

// cacheEntryLastUse returns when an entry was last used, falling back to when
// it was created; ok is false if neither is known.
func cacheEntryLastUse(mostRecentUseUnixNano, createdUnixNano int64) (_ time.Time, ok bool) {
	switch {
	case mostRecentUseUnixNano > 0:
		return time.Unix(0, mostRecentUseUnixNano), true
	case createdUnixNano > 0:
		return time.Unix(0, createdUnixNano), true
	default:
		return time.Time{}, false
	}
}

// What triggered a local cache GC run, as reported in the engine's metrics.
const (
	// LocalCacheGCTriggerScheduled is the GC that runs after sessions end.
	LocalCacheGCTriggerScheduled = "scheduled"
	// LocalCacheGCTriggerPressure is the GC the pressure monitor runs when
	// free disk space falls below the policy's minimum, or the cache's
	// metadata outgrows its maximum.
	LocalCacheGCTriggerPressure = "pressure"
	// LocalCacheGCTriggerShutdown is the GC the engine runs as it shuts down.
	LocalCacheGCTriggerShutdown = "shutdown"
	// LocalCacheGCTriggerManual is a client's prune of the local cache.
	LocalCacheGCTriggerManual = "manual"
)

// LocalCacheGCTriggers lists every trigger, so metrics can report each one
// from zero.
var LocalCacheGCTriggers = []string{
	LocalCacheGCTriggerScheduled,
	LocalCacheGCTriggerPressure,
	LocalCacheGCTriggerShutdown,
	LocalCacheGCTriggerManual,
}

func (reason localCacheGCReason) trigger() string {
	switch reason {
	case localCacheGCMonitor:
		return LocalCacheGCTriggerPressure
	case localCacheGCGracefulShutdown:
		return LocalCacheGCTriggerShutdown
	default:
		return LocalCacheGCTriggerScheduled
	}
}

// LocalCacheGCStats is what local cache GC has done to the disk since the
// engine started.
type LocalCacheGCStats struct {
	// Runs and ReclaimedBytes are keyed by trigger, and have every trigger in
	// LocalCacheGCTriggers.
	Runs           map[string]uint64
	ReclaimedBytes map[string]int64
	// PrunedUsedWithinBytes[i] is the disk space GC reclaimed from entries
	// that had been used within CacheRecencyWindows[i] when it pruned them.
	PrunedUsedWithinBytes []int64
}

// localCacheGCStatsRecorder accumulates LocalCacheGCStats. Its zero value is
// ready to use.
type localCacheGCStatsRecorder struct {
	mu                    sync.Mutex
	runs                  map[string]uint64
	reclaimedBytes        map[string]int64
	prunedUsedWithinBytes []int64
}

// record adds one GC run's disk prune, which started at prunedAt.
func (r *localCacheGCStatsRecorder) record(trigger string, report dagql.CachePruneReport, prunedAt time.Time) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.runs == nil {
		r.runs = map[string]uint64{}
		r.reclaimedBytes = map[string]int64{}
		r.prunedUsedWithinBytes = make([]int64, len(CacheRecencyWindows))
	}
	r.runs[trigger]++
	r.reclaimedBytes[trigger] += report.ReclaimedBytes
	for _, entry := range report.Entries {
		lastUse, ok := cacheEntryLastUse(entry.MostRecentUseTimeUnixNano, entry.CreatedTimeUnixNano)
		if !ok {
			continue
		}
		addUsedWithin(r.prunedUsedWithinBytes, prunedAt.Sub(lastUse), entry.SizeBytes)
	}
}

func (r *localCacheGCStatsRecorder) snapshot() LocalCacheGCStats {
	r.mu.Lock()
	defer r.mu.Unlock()
	stats := LocalCacheGCStats{
		Runs:                  make(map[string]uint64, len(LocalCacheGCTriggers)),
		ReclaimedBytes:        make(map[string]int64, len(LocalCacheGCTriggers)),
		PrunedUsedWithinBytes: make([]int64, len(CacheRecencyWindows)),
	}
	for _, trigger := range LocalCacheGCTriggers {
		stats.Runs[trigger] = r.runs[trigger]
		stats.ReclaimedBytes[trigger] = r.reclaimedBytes[trigger]
	}
	copy(stats.PrunedUsedWithinBytes, r.prunedUsedWithinBytes)
	return stats
}

// LocalCacheGCStats returns what local cache GC has done to the disk since
// the engine started.
func (srv *Server) LocalCacheGCStats() LocalCacheGCStats {
	return srv.localCacheGCStats.snapshot()
}
