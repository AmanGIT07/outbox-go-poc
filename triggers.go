package main

import (
	"context"
	"database/sql"
	"log/slog"
)

const (
	// PostgreSQL trigger function for outbox notifications
	triggerFunctionSQL = `
CREATE OR REPLACE FUNCTION notify_outbox_insert()
RETURNS TRIGGER AS $$
BEGIN
    BEGIN
        PERFORM pg_notify('outbox_events', NEW.id::text);
    EXCEPTION WHEN OTHERS THEN
        -- Log the error but don't fail the transaction
        -- The main transaction should not be rolled back due to notification failures
        NULL;
    END;
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;`

	// Trigger to call the function on INSERT
	triggerSQL = `
CREATE OR REPLACE TRIGGER outbox_insert_trigger
    AFTER INSERT ON outbox
    FOR EACH ROW
    EXECUTE FUNCTION notify_outbox_insert();`

	// Drop triggers (for cleanup)
	dropTriggerSQL = `
DROP TRIGGER IF EXISTS outbox_insert_trigger ON outbox;
DROP FUNCTION IF EXISTS notify_outbox_insert();`
)

// TriggerManager manages PostgreSQL triggers for immediate outbox processing
type TriggerManager struct {
	db     *sql.DB
	logger *slog.Logger
}

// NewTriggerManager creates a new trigger manager
func NewTriggerManager(db *sql.DB, logger *slog.Logger) *TriggerManager {
	return &TriggerManager{
		db:     db,
		logger: logger,
	}
}

// SetupTriggers creates the PostgreSQL triggers for immediate outbox processing
func (tm *TriggerManager) SetupTriggers(ctx context.Context) error {
	tm.logger.Info("Setting up PostgreSQL triggers for outbox table")

	// Create the trigger function
	if _, err := tm.db.ExecContext(ctx, triggerFunctionSQL); err != nil {
		tm.logger.Error("Failed to create trigger function", slog.String("err", err.Error()))
		return err
	}

	// Create the trigger
	if _, err := tm.db.ExecContext(ctx, triggerSQL); err != nil {
		tm.logger.Error("Failed to create trigger", slog.String("err", err.Error()))
		return err
	}

	tm.logger.Info("PostgreSQL triggers setup successfully")
	return nil
}

// CleanupTriggers removes the PostgreSQL triggers
func (tm *TriggerManager) CleanupTriggers(ctx context.Context) error {
	tm.logger.Info("Cleaning up PostgreSQL triggers")

	if _, err := tm.db.ExecContext(ctx, dropTriggerSQL); err != nil {
		tm.logger.Error("Failed to cleanup triggers", slog.String("err", err.Error()))
		return err
	}

	tm.logger.Info("PostgreSQL triggers cleaned up successfully")
	return nil
}
