package internal

type EventType string

const (
	Ping           EventType = "ping"
	V1InitialCells EventType = "v1.initialCells"
	V1CreateBCell  EventType = "v1.createBCell"
	V1CreateSCell  EventType = "v1.createSCell"
	V1DeleteBCell  EventType = "v1.deleteBCell"
)
