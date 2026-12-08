package internal

import (
	"encoding/json"
)

type QueueEvent struct {
	Type    EventType       `json:"type"`
	EventId string          `json:"eventId"`
	Payload json.RawMessage `json:"payload"`
}

type CellPayload struct {
	Name string `json:"name"`
	Num  int    `json:"num"`
}
