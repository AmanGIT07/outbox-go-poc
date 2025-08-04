package main

import (
	"context"
	"database/sql"
	"log/slog"
	"time"

	"github.com/lib/pq"
	"github.com/oagudo/outbox"
)

// NotificationListener handles PostgreSQL LISTEN/NOTIFY for immediate outbox processing
type NotificationListener struct {
	db        *sql.DB
	publisher outbox.MessagePublisher
	logger    *slog.Logger
	dbCtx     *outbox.DBContext
	done      chan bool
}

// NewNotificationListener creates a new notification listener
func NewNotificationListener(db *sql.DB, publisher outbox.MessagePublisher, dbCtx *outbox.DBContext, logger *slog.Logger) *NotificationListener {
	return &NotificationListener{
		db:        db,
		publisher: publisher,
		logger:    logger,
		dbCtx:     dbCtx,
		done:      make(chan bool),
	}
}

// Start begins listening for PostgreSQL notifications
func (nl *NotificationListener) Start(ctx context.Context) error {
	nl.logger.Info("Starting PostgreSQL LISTEN for immediate outbox processing")

	// Create a dedicated connection for LISTEN/NOTIFY
	listener := pq.NewListener(
		nl.getConnectionString(),
		10*time.Second, // minReconnectInterval
		time.Minute,    // maxReconnectInterval
		func(ev pq.ListenerEventType, err error) {
			if err != nil {
				nl.logger.Error("PostgreSQL listener error", slog.String("err", err.Error()))
			}
		},
	)
	defer listener.Close()

	// Start listening to the outbox_events channel
	if err := listener.Listen("outbox_events"); err != nil {
		nl.logger.Error("Failed to start listening", slog.String("err", err.Error()))
		return err
	}

	nl.logger.Info("Successfully started listening for outbox notifications")

	// Process notifications
	for {
		select {
		case <-ctx.Done():
			nl.logger.Info("Notification listener stopping due to context cancellation")
			return ctx.Err()
		case <-nl.done:
			nl.logger.Info("Notification listener stopped")
			return nil
		case notification := <-listener.Notify:
			if notification != nil {
				nl.handleNotification(ctx, notification.Extra)
			}
		case <-time.After(90 * time.Second):
			// Send ping to keep connection alive
			if err := listener.Ping(); err != nil {
				nl.logger.Error("Failed to ping listener", slog.String("err", err.Error()))
				return err
			}
		}
	}
}

// Stop stops the notification listener
func (nl *NotificationListener) Stop() {
	close(nl.done)
}

// handleNotification processes a single notification
func (nl *NotificationListener) handleNotification(ctx context.Context, msgID string) {
	nl.logger.Info("Received outbox notification", slog.String("msg_id", msgID))

	// Query the message from outbox table
	msg, err := nl.getMessageByID(ctx, msgID)
	if err != nil {
		nl.logger.Error("Failed to get message by ID",
			slog.String("msg_id", msgID),
			slog.String("err", err.Error()))
		return
	}

	if msg == nil {
		nl.logger.Warn("Message not found or already processed", slog.String("msg_id", msgID))
		return
	}

	// Attempt to publish immediately
	if err := nl.publisher.Publish(ctx, msg); err != nil {
		nl.logger.Error("Failed to publish message via notification",
			slog.String("msg_id", msgID),
			slog.String("err", err.Error()))
		// Don't return error - let background reader handle retry
		return
	}

	nl.logger.Info("Successfully published message via notification", slog.String("msg_id", msgID))

	// Mark as published and delete from outbox
	if err := nl.deleteMessage(ctx, msgID); err != nil {
		nl.logger.Error("Failed to delete published message",
			slog.String("msg_id", msgID),
			slog.String("err", err.Error()))
		// Continue - background reader will handle cleanup
	}
}

// getMessageByID retrieves a message from the outbox table by ID
func (nl *NotificationListener) getMessageByID(ctx context.Context, msgID string) (*outbox.Message, error) {
	query := `SELECT id, payload, metadata, created_at FROM outbox WHERE id = $1`

	var id string
	var payload, metadata []byte
	var createdAt time.Time

	err := nl.db.QueryRowContext(ctx, query, msgID).Scan(&id, &payload, &metadata, &createdAt)
	if err != nil {
		if err == sql.ErrNoRows {
			return nil, nil // Message not found or already published
		}
		return nil, err
	}

	// Handle nil metadata by providing empty JSON
	if metadata == nil {
		metadata = []byte("{}")
	}

	// Create outbox message with proper options
	msg := outbox.NewMessage(payload,
		outbox.WithMetadata(metadata),
		outbox.WithCreatedAt(createdAt))
	return msg, nil
}

// deleteMessage marks a message as published and deletes it
func (nl *NotificationListener) deleteMessage(ctx context.Context, msgID string) error {
	query := `DELETE FROM outbox WHERE id = $1`
	result, err := nl.db.ExecContext(ctx, query, msgID)
	if err != nil {
		return err
	}

	rowsAffected, err := result.RowsAffected()
	if err != nil {
		return err
	}

	if rowsAffected == 0 {
		nl.logger.Warn("Message was not deleted, might have been processed already", slog.String("msg_id", msgID))
	}

	return nil
}

// getConnectionString gets the database connection string from environment or default
func (nl *NotificationListener) getConnectionString() string {
	// Use the same DSN as the main application
	if dsn := getDSN(); dsn != "" {
		return dsn
	}
	return "postgres://user:password@localhost:5432/outboxdb?sslmode=disable"
}
