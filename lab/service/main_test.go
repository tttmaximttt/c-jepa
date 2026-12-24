package main

import "sync"

var metricsOnce sync.Once

// registerMetricsOnce initializes the package metrics for tests.
func registerMetricsOnce() { metricsOnce.Do(func() { registerMetrics("test") }) }
