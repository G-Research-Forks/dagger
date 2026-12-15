package main

import (
	"context"
	"net/http"
	"os"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/dagger/dagger/engine/server"
	"github.com/dagger/dagger/engine/slog"
)

var (
	connectedClientsGauge = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "dagger_connected_clients",
		Help: "Number of currently connected clients",
	})

	dagqlCacheEntriesGauge = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "dagger_dagql_cache_entries",
		Help: "Number of entries in the dagql cache",
	})

	dagqlCacheMetadataEstimatedBytesGauge = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "dagger_dagql_cache_metadata_estimated_bytes",
		Help: "Coarse structural memory estimate for the dagql cache in bytes",
	})

	localCacheTotalDiskSizeGauge = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "dagger_local_cache_total_disk_size_bytes",
		Help: "Total disk space consumed by the local cache in bytes",
	})

	localCacheEntriesGauge = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "dagger_local_cache_entries",
		Help: "Number of entries in the local cache",
	})

	localCacheCorruptDBResetGauge = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "dagger_local_cache_corrupt_db_reset",
		Help: "If set, the local cache database was found to be corrupt and reset",
	})

	localCacheRecentlyUsedDiskSizeGauge = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "dagger_local_cache_recently_used_disk_size_bytes",
		Help: "Disk space of the local cache entries used within the window, counting entries in use now",
	}, []string{"within"})

	localCacheActivelyUsedDiskSizeGauge = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "dagger_local_cache_actively_used_disk_size_bytes",
		Help: "Disk space of the local cache entries in use by sessions, which GC cannot prune",
	})

	localCacheOldestEntryLastUseGauge = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "dagger_local_cache_oldest_entry_last_use_timestamp_seconds",
		Help: "Unix time the least recently used local cache entry not in use was last used, or the time of measurement if there is none",
	})

	localCacheGCRunsDesc = prometheus.NewDesc(
		"dagger_local_cache_gc_runs_total",
		"Number of local cache GC runs over the disk cache, including those that pruned nothing, by what triggered them",
		[]string{"trigger"}, nil,
	)

	localCacheGCReclaimedBytesDesc = prometheus.NewDesc(
		"dagger_local_cache_gc_reclaimed_bytes_total",
		"Disk space local cache GC reclaimed, by what triggered it",
		[]string{"trigger"}, nil,
	)

	localCacheGCPrunedRecentlyUsedBytesDesc = prometheus.NewDesc(
		"dagger_local_cache_gc_pruned_recently_used_bytes_total",
		"Disk space local cache GC reclaimed from entries that had been used within the window when it pruned them",
		[]string{"within"}, nil,
	)
)

// localCacheGCCollector reports the totals of local cache GC at scrape time.
type localCacheGCCollector struct {
	stats func() server.LocalCacheGCStats
}

func (c localCacheGCCollector) Describe(ch chan<- *prometheus.Desc) {
	ch <- localCacheGCRunsDesc
	ch <- localCacheGCReclaimedBytesDesc
	ch <- localCacheGCPrunedRecentlyUsedBytesDesc
}

func (c localCacheGCCollector) Collect(ch chan<- prometheus.Metric) {
	stats := c.stats()
	for _, trigger := range server.LocalCacheGCTriggers {
		ch <- prometheus.MustNewConstMetric(localCacheGCRunsDesc, prometheus.CounterValue, float64(stats.Runs[trigger]), trigger)
		ch <- prometheus.MustNewConstMetric(localCacheGCReclaimedBytesDesc, prometheus.CounterValue, float64(stats.ReclaimedBytes[trigger]), trigger)
	}
	for i, window := range server.CacheRecencyWindows {
		ch <- prometheus.MustNewConstMetric(localCacheGCPrunedRecentlyUsedBytesDesc, prometheus.CounterValue, float64(stats.PrunedUsedWithinBytes[i]), window.Label)
	}
}

// setLocalCacheRecencyMetrics sets the recency gauges from a measurement.
func setLocalCacheRecencyMetrics(recency server.LocalCacheRecency) {
	for i, window := range server.CacheRecencyWindows {
		localCacheRecentlyUsedDiskSizeGauge.WithLabelValues(window.Label).Set(float64(recency.UsedWithinBytes[i]))
	}
	localCacheActivelyUsedDiskSizeGauge.Set(float64(recency.ActivelyUsedBytes))
	localCacheOldestEntryLastUseGauge.Set(float64(recency.OldestLastUse.UnixNano()) / 1e9)
}

// setupMetricsServer starts an HTTP server to expose Prometheus metrics
func setupMetricsServer(ctx context.Context, srv *server.Server, addr string) error {
	if err := prometheus.Register(connectedClientsGauge); err != nil {
		return err
	}
	if err := prometheus.Register(dagqlCacheEntriesGauge); err != nil {
		return err
	}
	if err := prometheus.Register(dagqlCacheMetadataEstimatedBytesGauge); err != nil {
		return err
	}
	if err := prometheus.Register(localCacheTotalDiskSizeGauge); err != nil {
		return err
	}
	if err := prometheus.Register(localCacheEntriesGauge); err != nil {
		return err
	}
	if err := prometheus.Register(localCacheCorruptDBResetGauge); err != nil {
		return err
	}
	if err := prometheus.Register(localCacheRecentlyUsedDiskSizeGauge); err != nil {
		return err
	}
	if err := prometheus.Register(localCacheActivelyUsedDiskSizeGauge); err != nil {
		return err
	}
	if err := prometheus.Register(localCacheOldestEntryLastUseGauge); err != nil {
		return err
	}
	if err := prometheus.Register(localCacheGCCollector{stats: srv.LocalCacheGCStats}); err != nil {
		return err
	}

	// Only update local cache metrics at most every 5 minutes to avoid excessive holding
	// of buildkit's DiskUsage lock.
	// Support an override of the default 5 minute interval; mainly used now so integ tests
	// don't have to wait 5 minutes for the metrics to be updated.
	cacheMetricsInterval := 5 * time.Minute
	if intervalStr, ok := os.LookupEnv("_EXPERIMENTAL_DAGGER_METRICS_CACHE_UPDATE_INTERVAL"); ok {
		if interval, err := time.ParseDuration(intervalStr); err == nil {
			cacheMetricsInterval = interval
		} else {
			slog.Warn("invalid _EXPERIMENTAL_DAGGER_METRICS_CACHE_UPDATE_INTERVAL value, using default 5 minutes", "error", err)
		}
	}
	go func() {
		updateMetrics := func() {
			entrySet, err := srv.EngineLocalCacheEntries(ctx)
			if err == nil {
				localCacheTotalDiskSizeGauge.Set(float64(entrySet.DiskSpaceBytes))
				localCacheEntriesGauge.Set(float64(entrySet.EntryCount))
				setLocalCacheRecencyMetrics(server.LocalCacheRecencyOf(entrySet, time.Now()))
			} else {
				slog.Error("failed to get local cache entries for prometheus metrics", "error", err)
			}
		}

		// do an initial update immediately
		updateMetrics()

		ticker := time.NewTicker(cacheMetricsInterval)
		for {
			select {
			case <-ctx.Done():
				slog.Info("metrics server context done, stopping cache metrics updates")
				return
			case <-ticker.C:
				updateMetrics()
			}
		}
	}()

	// Set up HTTP server
	http.HandleFunc("/metrics", func(w http.ResponseWriter, r *http.Request) {
		connectedClientsGauge.Set(float64(srv.ConnectedClients()))
		dagqlCacheEntriesGauge.Set(float64(srv.DagqlCacheEntries()))
		dagqlCacheMetadataEstimatedBytesGauge.Set(float64(srv.DagqlCacheMetadataEstimatedBytes()))

		var dbReset float64
		if srv.CorruptDBReset() {
			dbReset = 1
		}
		localCacheCorruptDBResetGauge.Set(dbReset)

		promhttp.Handler().ServeHTTP(w, r)
	})

	// Start server in a goroutine
	go func() {
		if err := http.ListenAndServe(addr, nil); err != nil {
			slog.Error("metrics server failed", "error", err)
		}
	}()

	slog.Info("metrics server started", "address", addr)
	return nil
}
