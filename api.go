package main

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"time"

	"github.com/google/uuid"
	"github.com/oagudo/outbox"
)

// TriggerRequest represents the incoming request structure
type TriggerRequest struct {
	Name   string `json:"name"`
	UserID int    `json:"user_id"`
}

// Organization represents our business entity
type Organization struct {
	ID        string    `json:"id"`
	Name      string    `json:"name"`
	UserID    int       `json:"user_id"`
	CreatedAt time.Time `json:"created_at"`
}

func TriggerHandler(writer *outbox.Writer, logger *slog.Logger) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var req TriggerRequest
		body, _ := io.ReadAll(r.Body)
		if err := json.Unmarshal(body, &req); err != nil {
			logger.Warn("invalid json", slog.String("err", err.Error()))
			http.Error(w, "invalid json", 400)
			return
		}
		// Create new organization entity (like their entity example)
		org := Organization{
			ID:        uuid.New().String(),
			Name:      req.Name,
			UserID:    req.UserID,
			CreatedAt: time.Now().UTC(),
		}

		// Marshal organization for outbox payload
		orgAsJSON, err := json.Marshal(map[string]interface{}{
			"event_type": "org.created",
			"data":       org,
		})
		if err != nil {
			logger.Error("failed to marshal organization", slog.String("err", err.Error()))
			http.Error(w, "internal error", 500)
			return
		}

		// Prepare message metadata (like their trace/correlation IDs)
		msgMetadata := map[string]string{
			"trace_id":       uuid.New().String(),
			"correlation_id": uuid.New().String(),
		}
		msgMetadataAsJSON, err := json.Marshal(msgMetadata)
		if err != nil {
			logger.Error("failed to marshal metadata", slog.String("err", err.Error()))
			http.Error(w, "internal error", 500)
			return
		}

		// Create outbox message and write in same transaction (EXACTLY like their example)
		msg := outbox.NewMessage(orgAsJSON,
			outbox.WithCreatedAt(org.CreatedAt),
			outbox.WithMetadata(msgMetadataAsJSON))

		err = writer.Write(r.Context(), msg, func(ctx context.Context, txQueryer outbox.TxQueryer) error {
			// Insert organization into database within the same transaction
			_, err := txQueryer.ExecContext(ctx,
				"INSERT INTO organization (id, name, user_id, created_at) VALUES ($1, $2, $3, $4)",
				org.ID, org.Name, org.UserID, org.CreatedAt,
			)
			return err
		})

		if err != nil {
			logger.Error("outbox write error", slog.String("err", err.Error()))
			http.Error(w, "outbox write error", 500)
			return
		}

		// Send response (return the created organization)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusCreated)
		json.NewEncoder(w).Encode(org)
	}
}
