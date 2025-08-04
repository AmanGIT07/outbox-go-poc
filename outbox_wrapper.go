package main

import (
	"context"
	"database/sql"
	"log/slog"
	"sync"

	"github.com/oagudo/outbox"
)

// OptimisticPublisherWrapper wraps a publisher to track successful publishes
type OptimisticPublisherWrapper struct {
	publisher      outbox.MessagePublisher
	db             *sql.DB
	logger         *slog.Logger
	successfulMsgs map[string]bool // Track messages that were successfully published optimistically
	mu             sync.RWMutex
}

// NewOptimisticPublisherWrapper creates a new wrapper
func NewOptimisticPublisherWrapper(publisher outbox.MessagePublisher, db *sql.DB, logger *slog.Logger) *OptimisticPublisherWrapper {
	return &OptimisticPublisherWrapper{
		publisher:      publisher,
		db:             db,
		logger:         logger,
		successfulMsgs: make(map[string]bool),
	}
}

// Publish implements the outbox.Publisher interface
func (w *OptimisticPublisherWrapper) Publish(ctx context.Context, msg *outbox.Message) error {
	w.logger.Info("OptimisticPublisherWrapper: Publishing message", slog.String("msg_id", msg.ID.String()))

	// Call the original publisher
	err := w.publisher.Publish(ctx, msg)

	if err == nil {
		// Success! Track this message and try to delete it from outbox
		w.markSuccessful(msg.ID.String())
		w.tryDeleteMessage(ctx, msg.ID.String())
	}

	return err
}

// markSuccessful marks a message as successfully published optimistically
func (w *OptimisticPublisherWrapper) markSuccessful(msgID string) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.successfulMsgs[msgID] = true
	w.logger.Info("OptimisticPublisherWrapper: Marked message as successful", slog.String("msg_id", msgID))
}

// isSuccessful checks if a message was already successfully published
func (w *OptimisticPublisherWrapper) isSuccessful(msgID string) bool {
	w.mu.RLock()
	defer w.mu.RUnlock()
	return w.successfulMsgs[msgID]
}

// tryDeleteMessage attempts to delete a successfully published message from outbox
func (w *OptimisticPublisherWrapper) tryDeleteMessage(ctx context.Context, msgID string) {
	query := `DELETE FROM outbox WHERE id = $1`
	result, err := w.db.ExecContext(ctx, query, msgID)

	if err != nil {
		w.logger.Error("OptimisticPublisherWrapper: Failed to delete message",
			slog.String("msg_id", msgID),
			slog.String("err", err.Error()))
		// Don't clean up tracking map on error - let background reader handle it
		return
	}

	rowsAffected, err := result.RowsAffected()
	if err != nil {
		w.logger.Error("OptimisticPublisherWrapper: Failed to get rows affected for delete",
			slog.String("msg_id", msgID),
			slog.String("err", err.Error()))
		// Don't clean up tracking map if we can't verify deletion
		return
	}

	if rowsAffected > 0 {
		w.logger.Info("OptimisticPublisherWrapper: Successfully deleted message from outbox",
			slog.String("msg_id", msgID),
			slog.Int64("rows_affected", rowsAffected))

		// Clean up our tracking map only after confirmed deletion
		w.mu.Lock()
		delete(w.successfulMsgs, msgID)
		w.mu.Unlock()
	} else {
		w.logger.Warn("OptimisticPublisherWrapper: Message not found in outbox for deletion",
			slog.String("msg_id", msgID))
		// Message might have already been deleted by background reader
		// Clean up tracking map anyway to prevent memory leaks
		w.mu.Lock()
		delete(w.successfulMsgs, msgID)
		w.mu.Unlock()
	}
}

// BackgroundPublisherWrapper wraps the background reader's publisher to skip already-successful messages
type BackgroundPublisherWrapper struct {
	publisher         outbox.MessagePublisher
	optimisticWrapper *OptimisticPublisherWrapper
	logger            *slog.Logger
}

// NewBackgroundPublisherWrapper creates a wrapper for the background reader
func NewBackgroundPublisherWrapper(publisher outbox.MessagePublisher, optimisticWrapper *OptimisticPublisherWrapper, logger *slog.Logger) *BackgroundPublisherWrapper {
	return &BackgroundPublisherWrapper{
		publisher:         publisher,
		optimisticWrapper: optimisticWrapper,
		logger:            logger,
	}
}

// Publish implements the outbox.Publisher interface for background processing
func (w *BackgroundPublisherWrapper) Publish(ctx context.Context, msg *outbox.Message) error {
	msgID := msg.ID.String()

	// Check if this message was already successfully published optimistically
	if w.optimisticWrapper.isSuccessful(msgID) {
		w.logger.Info("BackgroundPublisherWrapper: Skipping already-successful message",
			slog.String("msg_id", msgID))
		return nil // Return success to allow the reader to delete it
	}

	w.logger.Info("BackgroundPublisherWrapper: Publishing message via background reader",
		slog.String("msg_id", msgID))

	// This is a retry or the optimistic publish failed, so publish normally
	return w.publisher.Publish(ctx, msg)
}
