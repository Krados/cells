package main

import (
	"cells/internal"
	"context"
	"encoding/json"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/segmentio/kafka-go"
)

func TestProcessMessageUsesConsumptionOrder(t *testing.T) {
	addr := os.Getenv("CELLS_TEST_REDIS_ADDR")
	if addr == "" {
		t.Skip("set CELLS_TEST_REDIS_ADDR to run against Redis")
	}
	prefix := "cells:test:" + uuid.NewString()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	app := NewApplication(ctx, Config{
		RedisAddr:               addr,
		RedisCellsHashKey:       prefix + ":count",
		RedisEventIdKey:         prefix + ":event",
		RedisConsumeSequenceKey: prefix + ":consume-sequence",
	})
	app.Init()
	t.Cleanup(func() {
		defer app.Stop()
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := app.rdb.Del(ctx, app.config.RedisCellsHashKey, app.config.RedisEventIdKey,
			app.config.RedisConsumeSequenceKey).Err(); err != nil {
			t.Error(err)
		}
	})

	message := func(offset int64, eventType internal.EventType, id, name string, num int) kafka.Message {
		payload, err := json.Marshal(internal.CellPayload{Name: name, Num: num})
		if err != nil {
			t.Fatal(err)
		}
		value, err := json.Marshal(internal.QueueEvent{Type: eventType, EventId: id, Payload: payload})
		if err != nil {
			t.Fatal(err)
		}
		return kafka.Message{Topic: "queue-event", Offset: offset, Value: value}
	}

	lastSequence := ""
	apply := func(m kafka.Message) ConsumedEvent {
		t.Helper()
		broadcast, err := app.processMessage(m)
		if err != nil {
			t.Fatal(err)
		}
		var event ConsumedEvent
		if err := json.Unmarshal(broadcast, &event); err != nil {
			t.Fatalf("offset %d: %v", m.Offset, err)
		}
		sequence, err := uuid.Parse(event.ConsumeSequence)
		if err != nil || sequence.Version() != 7 || event.ConsumeSequence <= lastSequence {
			t.Fatalf("offset %d: consume sequence %q must be a UUIDv7 greater than %q", m.Offset, event.ConsumeSequence, lastSequence)
		}
		lastSequence = event.ConsumeSequence
		return event
	}

	first := apply(message(0, internal.V1CreateBCell, "01a277d6-1289-7084-8b9a-2eb7019b8f47", "cellws2", 0))
	apply(message(1, internal.V1CreateBCell, "01a277d6-13a7-7e8a-acc6-28b19aec5a6a", "cellws3", 0))
	oldID := "01a277d6-1159-7466-bced-88662f6d8a11"
	if event := apply(message(2, internal.V1CreateBCell, oldID, "cellws1", 0)); event.EventId != oldID {
		t.Fatalf("producer event ID changed to %q", event.EventId)
	}
	increment := message(2, internal.V1CreateSCell, "01a277d6-1400-7000-8000-000000000000", "cellws1", 1)
	last := apply(increment)
	keys := []string{app.config.RedisCellsHashKey, app.config.RedisEventIdKey, app.config.RedisConsumeSequenceKey}
	err := internal.UpdateSingleCellAndEventScript.Run(ctx, app.rdb, keys,
		first.EventId, first.ConsumeSequence, "cellws1", 1,
	).Err()
	if err == nil || !strings.Contains(err.Error(), "consume sequence must be greater") {
		t.Fatalf("expected stale consume sequence to be rejected, got %v", err)
	}

	var snapshot InitialCellsMsg
	if err := json.Unmarshal(app.ProcessV1InitialCells(), &snapshot); err != nil {
		t.Fatal(err)
	}
	slices.Sort(snapshot.Cells)
	if !slices.Equal(snapshot.Cells, []string{"cellws1:1", "cellws2:0", "cellws3:0"}) ||
		snapshot.ConsumeSequence != last.ConsumeSequence || snapshot.EventId != last.EventId {
		t.Fatalf("unexpected snapshot: %+v", snapshot)
	}
}
