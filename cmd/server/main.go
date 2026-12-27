package main

import (
	"context"
	"crypto/rand"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"tomato/internal/api"
	"tomato/internal/dispatch"
	"tomato/internal/edge"
	"tomato/internal/storage/postgres"
	"tomato/internal/telemetry"
)

func main() {
	if len(os.Args) == 2 && os.Args[1] == "--healthcheck" {
		os.Exit(runHealthcheck())
	}
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	slog.SetDefault(logger)
	if err := run(); err != nil {
		logger.Error("startup or shutdown failed", "error", err)
		os.Exit(1)
	}
}

func run() error {
	mode := strings.ToLower(env("APP_ENV", "development"))
	if mode != "production" && mode != "development" && mode != "evaluation" {
		return errors.New("invalid APP_ENV")
	}
	production := mode == "production"
	databaseURL := env("DATABASE_URL", "")
	redisURL := env("REDIS_URL", "")
	adminToken := env("ADMIN_API_TOKEN", "")
	webhookSecret := env("PAYMENT_WEBHOOK_SECRET", "")
	key := env("JWT_SECRET", "")
	eval, err := strconv.ParseBool(env("ENABLE_EVAL_ACTORS", "false"))
	if err != nil {
		return errors.New("invalid ENABLE_EVAL_ACTORS")
	}
	rpm, err := strconv.Atoi(env("RATE_LIMIT_RPM", "600"))
	if err != nil || rpm < 1 || rpm > 1000000 {
		return errors.New("invalid RATE_LIMIT_RPM")
	}
	maxStreams, err := strconv.Atoi(env("MAX_TRACKING_STREAMS", "1000"))
	if err != nil || maxStreams < 1 || maxStreams > 100000 {
		return errors.New("invalid MAX_TRACKING_STREAMS")
	}
	const evalSecret = "whsec_aiopen_r2_test"
	if production {
		if databaseURL == "" || redisURL == "" {
			return errors.New("production requires DATABASE_URL and REDIS_URL")
		}
		if eval || webhookSecret == "" || webhookSecret == evalSecret {
			return errors.New("use a private webhook secret and disable the evaluation hook in production")
		}
		if len(key) < 32 || key == "local-evaluation-signing-key-replace-me" {
			return errors.New("production requires JWT_SECRET with at least 32 characters")
		}
		if adminToken != "" && (len(adminToken) < 32 || adminToken == "local-development-admin-token-change-me") {
			return errors.New("use a private ADMIN_API_TOKEN of at least 32 characters")
		}
		if key == adminToken || key == webhookSecret || adminToken == webhookSecret {
			return errors.New("production credentials must be distinct")
		}
	} else if webhookSecret == "" {
		webhookSecret = evalSecret
	}

	jwtKey := []byte(key)
	if len(jwtKey) == 0 {
		jwtKey = make([]byte, 32)
		if _, err := rand.Read(jwtKey); err != nil {
			return err
		}
		slog.Warn("ephemeral JWT key, tokens will expire on restart")
	} else if len(jwtKey) < 32 {
		return errors.New("JWT_SECRET must contain at least 32 bytes")
	}
	root, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	startup, cancel := context.WithTimeout(root, 30*time.Second)
	defer cancel()
	options := api.HandlerOptions{
		EnableEvalActors: eval, AdminToken: adminToken, PaymentSecret: webhookSecret,
		JWTKey: jwtKey, Shutdown: root, MaxTrackingStreams: maxStreams,
	}
	if redisURL != "" {
		shared, err := edge.Open(startup, redisURL, os.Getenv("TRUSTED_PROXY_CIDRS"), rpm)
		if err != nil {
			return err
		}
		defer shared.Close()
		options.Limit = shared.Limit
		options.RedisPing = shared.Ping
		options.Tracker = shared.Tracking(root)
	} else {
		slog.Warn("Redis disabled for local development")
	}
	var workers sync.WaitGroup
	if databaseURL != "" {
		store, err := postgres.Open(startup, databaseURL)
		if err != nil {
			return err
		}
		defer store.Close()
		if options.Tracker != nil {
			store.Notify = options.Tracker.Notify
		}
		worker := dispatch.NewDurableWorker(store, store)
		options.Store, options.Dispatcher = store, worker
		workers.Go(func() { worker.Run(root) })
		workers.Go(func() { store.MonitorQueue(root) })
	} else {
		store := api.NewOrderStore()
		queue := dispatch.NewQueue()
		worker := dispatch.NewWorker(queue, store)
		options.Store, options.Dispatcher = store, queue
		workers.Go(func() { worker.Run(root) })
		workers.Go(func() { worker.Retry(root, store) })
		slog.Warn("using volatile development storage")
	}
	cancel()

	server := &http.Server{Addr: env("HTTP_ADDR", ":8080"), Handler: api.NewHandler(options),
		ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 15 * time.Second, WriteTimeout: 20 * time.Second,
		IdleTimeout: 90 * time.Second, MaxHeaderBytes: 64 << 10}
	metrics := &http.Server{Addr: env("METRICS_ADDR", "127.0.0.1:9091"), Handler: telemetry.Handler(),
		ReadHeaderTimeout: 3 * time.Second, ReadTimeout: 5 * time.Second, WriteTimeout: 10 * time.Second, IdleTimeout: 30 * time.Second}
	failed := make(chan error, 2)
	for _, srv := range []*http.Server{server, metrics} {
		go func() { failed <- srv.ListenAndServe() }()
	}
	slog.Info("serving Tomato", "api", server.Addr, "metrics", metrics.Addr, "mode", mode, "eval", eval)
	var serverErr error
	select {
	case serverErr = <-failed:
		stop()
	case <-root.Done():
	}
	shutdown, done := context.WithTimeout(context.Background(), 15*time.Second)
	defer done()
	if err := server.Shutdown(shutdown); err != nil {
		_ = server.Close()
		serverErr = err
	}
	if err := metrics.Shutdown(shutdown); err != nil {
		_ = metrics.Close()
		serverErr = err
	}
	workers.Wait()
	return serverErr
}

func runHealthcheck() int {
	client := &http.Client{Timeout: 2 * time.Second}
	address := env("HTTP_ADDR", ":8080")
	_, port, err := net.SplitHostPort(address)
	if err == nil {
		address = net.JoinHostPort("127.0.0.1", port)
	} else if strings.HasPrefix(address, ":") {
		address = "127.0.0.1" + address
	}
	response, err := client.Get("http://" + address + "/readyz")
	if err != nil {
		return 1
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return 1
	}
	return 0
}

func env(key, fallback string) string {
	if value := strings.TrimSpace(os.Getenv(key)); value != "" {
		return value
	}
	return fallback
}
