// cjepa-service is the one configurable building block used for every application
// component in the lab (api, orders, catalog, worker). Behaviour comes entirely from
// environment variables, so interventions are env changes and the same block appears
// in several systems, which is what lets learned component behaviour transfer.
package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"math/rand/v2"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/redis/go-redis/v9"
	"github.com/segmentio/kafka-go"
)

type Config struct {
	Name string
	Role string // "http" or "worker"
	Port int

	// HTTP server
	MaxConcurrency int // 0 = unlimited; otherwise requests queue for a slot
	CPUWorkUS      int // busy-loop microseconds per request / message
	ResponseBytes  int
	RequestTimeout time.Duration

	// Downstream HTTP
	DownstreamURLs []string
	ClientMaxConns int

	// Postgres
	PGDSN      string
	DBPoolSize int
	DBRowsScan int // rows read per read request (read amplification)

	// Redis cache (read-through in front of downstream/DB)
	RedisAddr    string
	CacheTTL     time.Duration
	CacheEnabled bool

	// Kafka
	KafkaBrokers      []string
	KafkaTopic        string
	KafkaGroup        string
	KafkaBatchSize    int
	KafkaBatchTimeout time.Duration
	WorkerConcurrency int
	// Max fetched-but-uncommitted messages per worker process (backpressure bound).
	WorkerMaxOutstanding int

	// Fault injection
	InjectLatency   time.Duration
	InjectErrorRate float64
}

func env(key, def string) string {
	if v, ok := os.LookupEnv(key); ok && v != "" {
		return v
	}
	return def
}

func envInt(key string, def int) int {
	v, err := strconv.Atoi(env(key, strconv.Itoa(def)))
	if err != nil {
		log.Fatalf("bad %s: %v", key, err)
	}
	return v
}

func envFloat(key string, def float64) float64 {
	v, err := strconv.ParseFloat(env(key, strconv.FormatFloat(def, 'f', -1, 64)), 64)
	if err != nil {
		log.Fatalf("bad %s: %v", key, err)
	}
	return v
}

func envList(key string) []string {
	v := env(key, "")
	if v == "" {
		return nil
	}
	return strings.Split(v, ",")
}

func loadConfig() Config {
	return Config{
		Name:                 env("SERVICE_NAME", "service"),
		Role:                 env("ROLE", "http"),
		Port:                 envInt("PORT", 8080),
		MaxConcurrency:       envInt("HTTP_MAX_CONCURRENCY", 0),
		CPUWorkUS:            envInt("CPU_WORK_US", 200),
		ResponseBytes:        envInt("RESPONSE_BYTES", 256),
		RequestTimeout:       time.Duration(envInt("REQUEST_TIMEOUT_MS", 5000)) * time.Millisecond,
		DownstreamURLs:       envList("DOWNSTREAM_URLS"),
		ClientMaxConns:       envInt("HTTP_CLIENT_MAX_CONNS", 64),
		PGDSN:                env("PG_DSN", ""),
		DBPoolSize:           envInt("DB_POOL_SIZE", 10),
		DBRowsScan:           envInt("DB_ROWS_SCAN", 10),
		RedisAddr:            env("REDIS_ADDR", ""),
		CacheTTL:             time.Duration(envInt("CACHE_TTL_S", 30)) * time.Second,
		CacheEnabled:         env("CACHE_ENABLED", "true") == "true",
		KafkaBrokers:         envList("KAFKA_BROKERS"),
		KafkaTopic:           env("KAFKA_TOPIC", "events"),
		KafkaGroup:           env("KAFKA_GROUP", "workers"),
		KafkaBatchSize:       envInt("KAFKA_BATCH_SIZE", 100),
		KafkaBatchTimeout:    time.Duration(envInt("KAFKA_LINGER_MS", 10)) * time.Millisecond,
		WorkerConcurrency:    envInt("WORKER_CONCURRENCY", 4),
		WorkerMaxOutstanding: envInt("WORKER_MAX_OUTSTANDING", 1000),
		InjectLatency:        time.Duration(envInt("INJECT_LATENCY_MS", 0)) * time.Millisecond,
		InjectErrorRate:      envFloat("INJECT_ERROR_RATE", 0),
	}
}

type App struct {
	cfg    Config
	sem    chan struct{}
	client *http.Client
	db     *pgxpool.Pool
	cache  *redis.Client
	writer *kafka.Writer
}

// burnCPU spins for roughly d to model request-handling compute.
func burnCPU(d time.Duration) {
	if d <= 0 {
		return
	}
	end := time.Now().Add(d)
	x := 1.0
	for time.Now().Before(end) {
		for i := 0; i < 200; i++ {
			x = x*1.0000001 + 0.0000001
		}
	}
	_ = x
}

func (a *App) handleWork(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	op := r.URL.Query().Get("op")
	if op != "write" {
		op = "read"
	}
	key := r.URL.Query().Get("key")
	if key == "" {
		key = strconv.Itoa(rand.IntN(10000))
	}
	code := http.StatusOK
	// Reject keys that cannot be stored (orders.item_id is INTEGER) before anything is
	// cached, published or written: a bad key in Kafka would be a permanent failure.
	if _, err := parseKey(key); err != nil {
		code = http.StatusBadRequest
		requestsTotal.WithLabelValues(op, strconv.Itoa(code)).Inc()
		http.Error(w, err.Error(), code)
		return
	}
	defer func() {
		requestsTotal.WithLabelValues(op, strconv.Itoa(code)).Inc()
		requestDuration.WithLabelValues(op).Observe(time.Since(start).Seconds())
	}()

	if a.sem != nil {
		queueDepth.Inc()
		waitStart := time.Now()
		select {
		case a.sem <- struct{}{}:
			queueDepth.Dec()
			queueWait.Observe(time.Since(waitStart).Seconds())
			defer func() { <-a.sem }()
		case <-r.Context().Done():
			queueDepth.Dec()
			code = http.StatusServiceUnavailable
			w.WriteHeader(code)
			return
		}
	}
	inflight.Inc()
	defer inflight.Dec()

	ctx, cancel := context.WithTimeout(r.Context(), a.cfg.RequestTimeout)
	defer cancel()

	if err := a.process(ctx, op, key, ""); err != nil {
		code = http.StatusInternalServerError
		if errors.Is(err, context.DeadlineExceeded) {
			code = http.StatusGatewayTimeout
		}
		http.Error(w, err.Error(), code)
		return
	}
	w.Header().Set("Content-Type", "application/octet-stream")
	_, _ = w.Write(make([]byte, a.cfg.ResponseBytes))
}

var errInjected = errors.New("injected error")

// process handles one request or consumed message. eventID is the producer-assigned
// identity of a Kafka event ("" for HTTP requests); it makes worker writes idempotent.
func (a *App) process(ctx context.Context, op, key, eventID string) error {
	if _, err := parseKey(key); err != nil {
		return err // permanent: retrying cannot fix the input
	}
	if a.cfg.InjectLatency > 0 {
		time.Sleep(a.cfg.InjectLatency)
	}
	if a.cfg.InjectErrorRate > 0 && rand.Float64() < a.cfg.InjectErrorRate {
		return errInjected
	}
	burnCPU(time.Duration(a.cfg.CPUWorkUS) * time.Microsecond)

	// Read-through cache.
	cacheKey := "item:" + key
	if a.cache != nil && a.cfg.CacheEnabled && op == "read" {
		if _, err := a.cache.Get(ctx, cacheKey).Result(); err == nil {
			cacheRequests.WithLabelValues("hit").Inc()
			return nil
		} else if !errors.Is(err, redis.Nil) {
			cacheRequests.WithLabelValues("error").Inc()
		} else {
			cacheRequests.WithLabelValues("miss").Inc()
		}
	}

	if a.writer != nil && op == "write" {
		msg := kafka.Message{
			Key:     []byte(key),
			Value:   []byte(strconv.FormatInt(time.Now().UnixNano(), 10)),
			Headers: []kafka.Header{{Key: eventIDHeader, Value: []byte(newEventID())}},
		}
		if err := a.writer.WriteMessages(ctx, msg); err != nil {
			return fmt.Errorf("kafka: %w", err)
		}
	}

	for _, u := range a.cfg.DownstreamURLs {
		if err := a.callDownstream(ctx, u, op, key); err != nil {
			return err
		}
	}

	if a.db != nil {
		if err := a.dbOp(ctx, op, key, eventID); err != nil {
			return err
		}
	}

	if a.cache != nil && a.cfg.CacheEnabled && op == "read" {
		_ = a.cache.Set(ctx, cacheKey, "1", a.cfg.CacheTTL).Err()
	}
	return nil
}

func (a *App) callDownstream(ctx context.Context, base, op, key string) error {
	start := time.Now()
	target := base
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, fmt.Sprintf("%s?op=%s&key=%s", base, op, key), nil)
	if err != nil {
		return err
	}
	resp, err := a.client.Do(req)
	downstreamDuration.WithLabelValues(target).Observe(time.Since(start).Seconds())
	if err != nil {
		downstreamErrors.WithLabelValues(target).Inc()
		return fmt.Errorf("downstream %s: %w", target, err)
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
	if resp.StatusCode >= 400 {
		downstreamErrors.WithLabelValues(target).Inc()
		return fmt.Errorf("downstream %s: status %d", target, resp.StatusCode)
	}
	return nil
}

func (a *App) dbOp(ctx context.Context, op, key, eventID string) error {
	id, err := parseKey(key)
	if err != nil {
		return err
	}
	start := time.Now()
	if op == "write" {
		_, err = a.db.Exec(ctx, insertOrderSQL, id, "x", nullIfEmpty(eventID))
	} else {
		rows, qerr := a.db.Query(ctx, `SELECT id, payload FROM items WHERE id >= $1 ORDER BY id LIMIT $2`, id, a.cfg.DBRowsScan)
		if err = qerr; err == nil {
			for rows.Next() {
			}
			err = rows.Err()
			rows.Close()
		}
	}
	dbQueryDuration.WithLabelValues(op).Observe(time.Since(start).Seconds())
	if err != nil {
		return fmt.Errorf("db: %w", err)
	}
	return nil
}

func (a *App) runWorker(ctx context.Context) {
	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:  a.cfg.KafkaBrokers,
		Topic:    a.cfg.KafkaTopic,
		GroupID:  a.cfg.KafkaGroup,
		MinBytes: 1,
		MaxBytes: 10e6,
		MaxWait:  50 * time.Millisecond,
	})
	defer reader.Close()

	go func() {
		t := time.NewTicker(2 * time.Second)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
				consumerLag.Set(float64(reader.Stats().Lag))
			}
		}
	}()

	// Bounded: if one offset keeps failing, fetching pauses once maxOutstanding
	// messages are waiting behind it, instead of buffering without limit.
	tracker := newOffsetTracker(a.cfg.WorkerMaxOutstanding)
	commits := make(chan kafka.Message, a.cfg.WorkerMaxOutstanding)
	c := newCommitter(reader.CommitMessages, 50*time.Millisecond, 5*time.Second)
	go c.run(ctx, commits)

	msgs := make(chan kafka.Message, a.cfg.WorkerConcurrency)
	for i := 0; i < a.cfg.WorkerConcurrency; i++ {
		go func() {
			for m := range msgs {
				if !a.processWithRetry(ctx, m) {
					continue // shutting down: leave it uncommitted so it is redelivered
				}
				if last, ok := tracker.Complete(m); ok {
					commits <- last
				}
			}
		}()
	}
	for {
		m, err := reader.FetchMessage(ctx)
		if err != nil {
			if ctx.Err() != nil {
				close(msgs)
				return
			}
			log.Printf("fetch: %v", err)
			time.Sleep(time.Second)
			continue
		}
		if err := tracker.Add(ctx, m); err != nil { // blocks while the window is full
			close(msgs)
			return
		}
		msgs <- m
	}
}

// processWithRetry retries a failed message (e.g. Postgres restarting) with capped
// exponential backoff until it succeeds. It returns false only on shutdown, in which
// case the message must not be committed.
// processWithRetry retries transient failures (e.g. Postgres restarting) with capped
// exponential backoff until success. A permanent failure (invalid input, constraint or
// data errors) is quarantined to the dead_letters table instead, so it cannot block its
// partition forever. It returns true when the message may be committed and false only
// on shutdown, in which case the message stays uncommitted and is redelivered.
func (a *App) processWithRetry(ctx context.Context, m kafka.Message) bool {
	start := time.Now()
	backoff := 50 * time.Millisecond
	wait := func() bool {
		select {
		case <-ctx.Done():
			return false
		case <-time.After(backoff):
		}
		if backoff < 2*time.Second {
			backoff *= 2
		}
		return true
	}
	for {
		inflight.Inc()
		err := a.process(ctx, "write", string(m.Key), eventIDOf(m))
		inflight.Dec()
		if err == nil {
			messagesProcessed.WithLabelValues("ok").Inc()
			requestDuration.WithLabelValues("consume").Observe(time.Since(start).Seconds())
			if ns, perr := strconv.ParseInt(string(m.Value), 10, 64); perr == nil {
				messageE2E.Observe(time.Since(time.Unix(0, ns)).Seconds())
			}
			return true
		}
		messagesProcessed.WithLabelValues("error").Inc()
		if isPermanent(err) {
			// Durable before advancing: keep retrying the quarantine write itself.
			for {
				qerr := a.quarantine(ctx, m, err)
				if qerr == nil {
					messagesQuarantined.Inc()
					log.Printf("quarantined partition=%d offset=%d key=%q: %v", m.Partition, m.Offset, m.Key, err)
					return true
				}
				log.Printf("quarantine partition=%d offset=%d: %v (will retry)", m.Partition, m.Offset, qerr)
				if !wait() {
					return false
				}
			}
		}
		messageRetries.Inc()
		if !wait() {
			return false
		}
	}
}

func (a *App) collectPoolStats(ctx context.Context) {
	t := time.NewTicker(2 * time.Second)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			s := a.db.Stat()
			dbPoolAcquired.Set(float64(s.AcquiredConns()))
			dbPoolMax.Set(float64(s.MaxConns()))
			dbPoolAcquireWaitSeconds.Set(s.AcquireDuration().Seconds())
			dbPoolEmptyAcquires.Set(float64(s.EmptyAcquireCount()))
		}
	}
}

func main() {
	cfg := loadConfig()
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	registerMetrics(cfg.Name)

	app := &App{cfg: cfg}
	if cfg.MaxConcurrency > 0 {
		app.sem = make(chan struct{}, cfg.MaxConcurrency)
	}
	app.client = &http.Client{Transport: &http.Transport{
		MaxConnsPerHost:     cfg.ClientMaxConns,
		MaxIdleConnsPerHost: cfg.ClientMaxConns,
	}}

	if cfg.PGDSN != "" {
		pcfg, err := pgxpool.ParseConfig(cfg.PGDSN)
		if err != nil {
			log.Fatalf("pg config: %v", err)
		}
		pcfg.MaxConns = int32(cfg.DBPoolSize)
		var pool *pgxpool.Pool
		for i := 0; i < 30; i++ { // datastores may still be starting
			if pool, err = pgxpool.NewWithConfig(ctx, pcfg); err == nil {
				if err = pool.Ping(ctx); err == nil {
					break
				}
			}
			time.Sleep(time.Second)
		}
		if err != nil {
			log.Fatalf("pg connect: %v", err)
		}
		app.db = pool
		go app.collectPoolStats(ctx)
	}
	if cfg.RedisAddr != "" {
		app.cache = redis.NewClient(&redis.Options{Addr: cfg.RedisAddr})
	}
	if len(cfg.KafkaBrokers) > 0 && cfg.Role == "http" {
		app.writer = &kafka.Writer{
			Addr:                   kafka.TCP(cfg.KafkaBrokers...),
			Topic:                  cfg.KafkaTopic,
			Balancer:               &kafka.Hash{},
			BatchSize:              cfg.KafkaBatchSize,
			BatchTimeout:           cfg.KafkaBatchTimeout,
			AllowAutoTopicCreation: true,
		}
		defer app.writer.Close()
	}

	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.Handler())
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	if cfg.Role == "http" {
		mux.HandleFunc("/work", app.handleWork)
	}
	srv := &http.Server{Addr: fmt.Sprintf(":%d", cfg.Port), Handler: mux}
	go func() {
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Fatalf("listen: %v", err)
		}
	}()
	if cfg.Role == "worker" {
		go app.runWorker(ctx)
	}
	log.Printf("%s started role=%s port=%d", cfg.Name, cfg.Role, cfg.Port)
	<-ctx.Done()
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = srv.Shutdown(shutdownCtx)
}
