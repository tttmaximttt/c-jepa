package main

import "github.com/prometheus/client_golang/prometheus"

// Latency buckets from 0.5 ms to ~16 s.
var latencyBuckets = prometheus.ExponentialBuckets(0.0005, 2, 16)

var (
	requestsTotal            *prometheus.CounterVec
	requestDuration          *prometheus.HistogramVec
	inflight                 prometheus.Gauge
	queueDepth               prometheus.Gauge
	queueWait                prometheus.Histogram
	downstreamDuration       *prometheus.HistogramVec
	downstreamErrors         *prometheus.CounterVec
	cacheRequests            *prometheus.CounterVec
	dbQueryDuration          *prometheus.HistogramVec
	dbPoolAcquired           prometheus.Gauge
	dbPoolMax                prometheus.Gauge
	dbPoolAcquireWaitSeconds prometheus.Gauge
	dbPoolEmptyAcquires      prometheus.Gauge
	consumerLag              prometheus.Gauge
	messagesProcessed        *prometheus.CounterVec
	messageE2E               prometheus.Histogram
	messageRetries           prometheus.Counter
	commitErrors             prometheus.Counter
	messagesQuarantined      prometheus.Counter
)

func registerMetrics(service string) {
	c := prometheus.Labels{"service": service}
	requestsTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "cjepa_requests_total", Help: "Requests handled.", ConstLabels: c}, []string{"op", "code"})
	requestDuration = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name: "cjepa_request_duration_seconds", Help: "Server-side latency (HTTP request or consumed message).",
		Buckets: latencyBuckets, ConstLabels: c}, []string{"op"})
	inflight = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "cjepa_inflight", Help: "Requests being processed.", ConstLabels: c})
	queueDepth = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "cjepa_queue_depth", Help: "Requests waiting for a concurrency slot.", ConstLabels: c})
	queueWait = prometheus.NewHistogram(prometheus.HistogramOpts{
		Name: "cjepa_queue_wait_seconds", Help: "Time waiting for a concurrency slot.",
		Buckets: latencyBuckets, ConstLabels: c})
	downstreamDuration = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name: "cjepa_downstream_duration_seconds", Help: "Client-side latency per downstream (edge metric).",
		Buckets: latencyBuckets, ConstLabels: c}, []string{"target"})
	downstreamErrors = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "cjepa_downstream_errors_total", Help: "Downstream call failures.", ConstLabels: c}, []string{"target"})
	cacheRequests = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "cjepa_cache_requests_total", Help: "Cache lookups.", ConstLabels: c}, []string{"result"})
	dbQueryDuration = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name: "cjepa_db_query_duration_seconds", Help: "DB query latency including pool acquire.",
		Buckets: latencyBuckets, ConstLabels: c}, []string{"op"})
	dbPoolAcquired = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "cjepa_db_pool_acquired", Help: "Connections in use.", ConstLabels: c})
	dbPoolMax = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "cjepa_db_pool_max", Help: "Pool size.", ConstLabels: c})
	dbPoolAcquireWaitSeconds = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "cjepa_db_pool_acquire_seconds_total", Help: "Cumulative time spent acquiring connections.", ConstLabels: c})
	dbPoolEmptyAcquires = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "cjepa_db_pool_empty_acquires_total", Help: "Acquires that had to wait for a connection.", ConstLabels: c})
	consumerLag = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "cjepa_consumer_lag", Help: "Kafka consumer lag (messages).", ConstLabels: c})
	messagesProcessed = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "cjepa_messages_processed_total", Help: "Messages consumed.", ConstLabels: c}, []string{"status"})
	messageE2E = prometheus.NewHistogram(prometheus.HistogramOpts{
		Name: "cjepa_message_e2e_seconds", Help: "Produce-to-processed latency.",
		Buckets: latencyBuckets, ConstLabels: c})

	messageRetries = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "cjepa_message_retries_total", Help: "Failed message processing attempts that were retried.", ConstLabels: c})
	commitErrors = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "cjepa_kafka_commit_errors_total", Help: "Failed Kafka offset commits.", ConstLabels: c})

	messagesQuarantined = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "cjepa_messages_quarantined_total", Help: "Permanently failing messages moved to dead_letters.", ConstLabels: c})

	prometheus.MustRegister(messageRetries, commitErrors, messagesQuarantined,
		requestsTotal, requestDuration, inflight, queueDepth, queueWait,
		downstreamDuration, downstreamErrors, cacheRequests, dbQueryDuration, dbPoolAcquired,
		dbPoolMax, dbPoolAcquireWaitSeconds, dbPoolEmptyAcquires, consumerLag, messagesProcessed, messageE2E)
}
