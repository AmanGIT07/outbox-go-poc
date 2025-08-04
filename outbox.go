package main

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"math/rand"

	"github.com/oagudo/outbox"
)

type AuditPublisher struct {
	Log *slog.Logger
}

func (a *AuditPublisher) Publish(ctx context.Context, msg *outbox.Message) error {
	var payload map[string]interface{}
	_ = json.Unmarshal(msg.Payload, &payload)

	var metadata map[string]interface{}
	if len(msg.Metadata) > 0 {
		_ = json.Unmarshal(msg.Metadata, &metadata)
	}

	a.Log.Info("Publishing to mock audit API",
		slog.Any("payload", payload),
		slog.Any("metadata", metadata),
		slog.String("msg_id", msg.ID.String()))

	// Simulate random success/failure
	if rand.Intn(2) == 0 {
		return errors.New("mock failure")
	}
	return nil
}
