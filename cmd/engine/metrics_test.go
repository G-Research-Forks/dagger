package main

import (
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"

	"github.com/dagger/dagger/engine/server"
)

func TestLocalCacheGCCollector(t *testing.T) {
	stats := server.LocalCacheGCStats{
		Runs:                  map[string]uint64{"scheduled": 2, "pressure": 1, "shutdown": 0, "manual": 0},
		ReclaimedBytes:        map[string]int64{"scheduled": 300, "pressure": 50, "shutdown": 0, "manual": 0},
		PrunedUsedWithinBytes: []int64{10, 20, 30, 350},
	}
	reg := prometheus.NewPedanticRegistry()
	require.NoError(t, reg.Register(localCacheGCCollector{stats: func() server.LocalCacheGCStats { return stats }}))

	families, err := reg.Gather()
	require.NoError(t, err)
	got := map[string]map[string]float64{}
	for _, family := range families {
		values := map[string]float64{}
		for _, metric := range family.GetMetric() {
			require.Len(t, metric.GetLabel(), 1)
			values[metric.GetLabel()[0].GetValue()] = metric.GetCounter().GetValue()
		}
		got[family.GetName()] = values
	}
	require.Equal(t, map[string]map[string]float64{
		"dagger_local_cache_gc_runs_total": {
			"scheduled": 2, "pressure": 1, "shutdown": 0, "manual": 0,
		},
		"dagger_local_cache_gc_reclaimed_bytes_total": {
			"scheduled": 300, "pressure": 50, "shutdown": 0, "manual": 0,
		},
		"dagger_local_cache_gc_pruned_recently_used_bytes_total": {
			"1h": 10, "1d": 20, "7d": 30, "30d": 350,
		},
	}, got)
}
