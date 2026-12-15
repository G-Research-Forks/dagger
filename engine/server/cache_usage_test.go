package server

import (
	"testing"
	"time"

	"github.com/dagger/dagger/core"
	"github.com/dagger/dagger/dagql"
	"github.com/stretchr/testify/require"
)

func TestLocalCacheRecencyOf(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	ago := func(d time.Duration) int { return int(now.Add(-d).UnixNano()) }
	set := &core.EngineCacheEntrySet{EntriesList: []*core.EngineCacheEntry{
		{DiskSpaceBytes: 10, MostRecentUseTimeUnixNano: ago(30 * time.Minute)},
		{DiskSpaceBytes: 20, MostRecentUseTimeUnixNano: ago(2 * 24 * time.Hour)},
		{DiskSpaceBytes: 40, MostRecentUseTimeUnixNano: ago(40 * 24 * time.Hour)},
		// In use now, so recent whatever its timestamp, and never the oldest.
		{DiskSpaceBytes: 80, MostRecentUseTimeUnixNano: ago(90 * 24 * time.Hour), ActivelyUsed: true},
		// Never used: falls back to when it was created.
		{DiskSpaceBytes: 160, CreatedTimeUnixNano: ago(10 * 24 * time.Hour)},
		// No time at all: counted in no window.
		{DiskSpaceBytes: 320},
	}}

	recency := LocalCacheRecencyOf(set, now)
	require.Equal(t, []int64{90, 90, 110, 270}, recency.UsedWithinBytes, "1h, 1d, 7d and 30d")
	require.Equal(t, int64(80), recency.ActivelyUsedBytes)
	require.True(t, recency.OldestLastUse.Equal(now.Add(-40*24*time.Hour)), "got %v", recency.OldestLastUse)
}

func TestLocalCacheRecencyOfEmptyCache(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	for _, set := range []*core.EngineCacheEntrySet{nil, {}} {
		recency := LocalCacheRecencyOf(set, now)
		require.Equal(t, make([]int64, len(CacheRecencyWindows)), recency.UsedWithinBytes)
		require.Zero(t, recency.ActivelyUsedBytes)
		require.Equal(t, now, recency.OldestLastUse, "with nothing idle, the oldest last use is the measurement itself")
	}
}

func TestLocalCacheGCStatsRecorder(t *testing.T) {
	t.Parallel()

	var recorder localCacheGCStatsRecorder
	empty := recorder.snapshot()
	require.Len(t, empty.Runs, len(LocalCacheGCTriggers), "every trigger is reported before any GC runs")
	require.Len(t, empty.ReclaimedBytes, len(LocalCacheGCTriggers))
	require.Equal(t, make([]int64, len(CacheRecencyWindows)), empty.PrunedUsedWithinBytes)

	prunedAt := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	ago := func(d time.Duration) int64 { return prunedAt.Add(-d).UnixNano() }
	recorder.record(LocalCacheGCTriggerScheduled, dagql.CachePruneReport{
		ReclaimedBytes: 30,
		Entries: []dagql.CacheUsageEntry{
			{SizeBytes: 10, MostRecentUseTimeUnixNano: ago(30 * time.Minute)},
			{SizeBytes: 20, MostRecentUseTimeUnixNano: ago(3 * 24 * time.Hour)},
		},
	}, prunedAt)
	// A run that found nothing to prune still counts as a run.
	recorder.record(LocalCacheGCTriggerPressure, dagql.CachePruneReport{}, prunedAt)

	stats := recorder.snapshot()
	require.Equal(t, map[string]uint64{"scheduled": 1, "pressure": 1, "shutdown": 0, "manual": 0}, stats.Runs)
	require.Equal(t, map[string]int64{"scheduled": 30, "pressure": 0, "shutdown": 0, "manual": 0}, stats.ReclaimedBytes)
	require.Equal(t, []int64{10, 10, 30, 30}, stats.PrunedUsedWithinBytes, "1h, 1d, 7d and 30d")

	stats.Runs[LocalCacheGCTriggerScheduled] = 99
	stats.PrunedUsedWithinBytes[0] = 99
	again := recorder.snapshot()
	require.Equal(t, uint64(1), again.Runs[LocalCacheGCTriggerScheduled], "a snapshot is a copy")
	require.Equal(t, int64(10), again.PrunedUsedWithinBytes[0], "a snapshot is a copy")
}

func TestLocalCacheGCReasonTrigger(t *testing.T) {
	t.Parallel()

	require.Equal(t, LocalCacheGCTriggerScheduled, localCacheGCScheduled.trigger())
	require.Equal(t, LocalCacheGCTriggerPressure, localCacheGCMonitor.trigger())
	require.Equal(t, LocalCacheGCTriggerShutdown, localCacheGCGracefulShutdown.trigger())
}

func TestGCRecordsLocalCacheGCStats(t *testing.T) {
	t.Parallel()

	cache := newGCTestCache(t)
	ctx := addGCTestPersistable(t, cache, "gc-stats", "gcStats", gcTestTrackedInt{
		Int:       dagql.NewInt(1),
		sizeBytes: 100,
		identity:  "gc-stats",
	})
	require.NoError(t, cache.ReleaseSession(ctx, "gc-stats"))

	srv := &Server{
		rootDir:          t.TempDir(),
		engineCache:      cache,
		workerGCPolicies: []dagqlCachePrunePolicy{{All: true, MaxUsedSpace: 1}},
	}
	require.NoError(t, srv.gcLocked(t.Context(), localCacheGCMonitor))

	stats := srv.LocalCacheGCStats()
	require.Equal(t, uint64(1), stats.Runs[LocalCacheGCTriggerPressure])
	require.Equal(t, int64(100), stats.ReclaimedBytes[LocalCacheGCTriggerPressure])
	require.Equal(t, []int64{100, 100, 100, 100}, stats.PrunedUsedWithinBytes, "the entry was used moments before GC pruned it")
	require.Zero(t, stats.Runs[LocalCacheGCTriggerScheduled])
}

func TestManualPruneRecordsLocalCacheGCStats(t *testing.T) {
	t.Parallel()

	cache := newGCTestCache(t)
	ctx := addGCTestPersistable(t, cache, "manual-gc-stats", "manualGCStats", gcTestTrackedInt{
		Int:       dagql.NewInt(1),
		sizeBytes: 100,
		identity:  "manual-gc-stats",
	})
	require.NoError(t, cache.ReleaseSession(ctx, "manual-gc-stats"))

	srv := &Server{rootDir: t.TempDir(), engineCache: cache}
	set, err := srv.PruneEngineLocalCacheEntries(t.Context(), core.EngineCachePruneOptions{MaxUsedSpace: "1"})
	require.NoError(t, err)
	require.Equal(t, 1, set.EntryCount)

	stats := srv.LocalCacheGCStats()
	require.Equal(t, uint64(1), stats.Runs[LocalCacheGCTriggerManual])
	require.Equal(t, int64(set.DiskSpaceBytes), stats.ReclaimedBytes[LocalCacheGCTriggerManual])
	require.Equal(t, int64(100), stats.ReclaimedBytes[LocalCacheGCTriggerManual])
}
