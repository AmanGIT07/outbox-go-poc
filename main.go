package main

import (
	"context"
	"log"
	"log/slog"
	"net/http"
	"os"
	"strconv"
	"time"

	_ "github.com/lib/pq" // PostgreSQL driver for LISTEN/NOTIFY
	"github.com/oagudo/outbox"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	ctx := context.Background()

	dsn := getDSN()
	dbconn, err := New(ctx, dsn, logger)
	if err != nil {
		logger.Error("DB connect failed", slog.String("err", err.Error()))
		os.Exit(1)
	}
	if err := dbconn.Migrate(ctx, logger); err != nil {
		os.Exit(1)
	}

	dbCtx := outbox.NewDBContext(dbconn.SQL, outbox.SQLDialectPostgres)

	// Create the base publisher
	basePublisher := &AuditPublisher{Log: logger}

	// Create the optimistic publisher wrapper that will delete successful messages
	optimisticWrapper := NewOptimisticPublisherWrapper(basePublisher, dbconn.SQL, logger)

	// Create background publisher wrapper that skips already-successful messages
	backgroundWrapper := NewBackgroundPublisherWrapper(basePublisher, optimisticWrapper, logger)

	// Enable optimistic publishing in writer with the wrapper
	writer := outbox.NewWriter(dbCtx, outbox.WithOptimisticPublisher(optimisticWrapper))

	// Start the Reader (background dispatcher) with the background wrapper
	reader := outbox.NewReader(
		dbCtx,
		backgroundWrapper, // Use the background wrapper instead of base publisher
		outbox.WithInterval(10*time.Second),
		outbox.WithExponentialDelay(200*time.Millisecond, 10*time.Second),
		outbox.WithMaxAttempts(3),
		outbox.WithDeleteBatchSize(1),
	)
	go reader.Start()
	defer reader.Stop(context.Background())

	// Error and DLQ handling
	go func() {
		for err := range reader.Errors() {
			logger.Error("outbox reader error", slog.String("err", err.Error()))
		}
	}()
	go func() {
		for msg := range reader.DiscardedMessages() {
			logger.Error("outbox DLQ", slog.String("payload", string(msg.Payload)))
			// Optionally write to dead_letter.log here
		}
	}()

	// Setup triggers if enabled
	enableTriggers := getEnvBool("ENABLE_TRIGGERS", false)
	if enableTriggers {
		triggerManager := NewTriggerManager(dbconn.SQL, logger)
		if err := triggerManager.SetupTriggers(ctx); err != nil {
			logger.Error("Failed to setup triggers", slog.String("err", err.Error()))
			os.Exit(1)
		}

		// Start notification listener for immediate processing
		listener := NewNotificationListener(dbconn.SQL, basePublisher, dbCtx, logger)
		go func() {
			if err := listener.Start(ctx); err != nil {
				logger.Error("Notification listener failed", slog.String("err", err.Error()))
			}
		}()
		defer listener.Stop()

		logger.Info("Trigger-based immediate publishing enabled")
	}

	// Determine if we should run HTTP server
	runHTTPServer := getEnvBool("RUN_HTTP_SERVER", true)
	if runHTTPServer {
		http.HandleFunc("POST /trigger", TriggerHandler(writer, logger))
		logger.Info("Listening on :8080")
		log.Fatal(http.ListenAndServe(":8080", nil))
	} else {
		logger.Info("Running in sidecar mode (no HTTP server)")
		// Keep the application running for background processing
		select {}
	}
}

// getDSN gets the database connection string from environment or returns default
func getDSN() string {
	dsn := os.Getenv("DB_DSN")
	if dsn == "" {
		dsn = "postgres://user:password@localhost:5432/outboxdb?sslmode=disable"
	}
	return dsn
}

// getEnvBool gets a boolean environment variable with a default value
func getEnvBool(key string, defaultValue bool) bool {
	value := os.Getenv(key)
	if value == "" {
		return defaultValue
	}

	boolValue, err := strconv.ParseBool(value)
	if err != nil {
		return defaultValue
	}

	return boolValue
}
