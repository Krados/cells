package main

import (
	"cells/internal"
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/google/uuid"

	"github.com/lesismal/nbio/nbhttp"
	"github.com/lesismal/nbio/nbhttp/websocket"
	"github.com/segmentio/kafka-go"
)

type Application struct {
	name           string
	kafkaBrokerURL string
	kafkaTopic     string
	parent         context.Context
	wsEngine       *nbhttp.Engine
	upgrader       *websocket.Upgrader
	kWriter        *kafka.Writer
}

func NewApplication(ctx context.Context, name string, kafkaBrokerURL string, kafkaTopic string) *Application {
	app := &Application{
		name:           name,
		kafkaBrokerURL: kafkaBrokerURL,
		kafkaTopic:     kafkaTopic,
		parent:         ctx,
	}

	app.upgrader = func() *websocket.Upgrader {
		u := websocket.NewUpgrader()
		u.CheckOrigin = func(r *http.Request) bool {
			return true
		}
		u.OnOpen(func(c *websocket.Conn) {
			app.writeV1CreateSCell()
			log.Println("OnOpen:", c.RemoteAddr().String())
		})
		u.OnMessage(func(c *websocket.Conn, messageType websocket.MessageType, data []byte) {
		})
		u.OnClose(func(c *websocket.Conn, err error) {
			app.writeV1DeleteSCell()
			log.Println("OnClose:", c.RemoteAddr().String())
		})
		return u
	}()

	return app
}

func (a *Application) onWebsocket(w http.ResponseWriter, r *http.Request) {
	conn, err := a.upgrader.Upgrade(w, r, nil)
	if err != nil {
		panic(err)
	}
	_ = conn
}

func (a *Application) Init() {
	mux := &http.ServeMux{}
	mux.HandleFunc("/echo", a.onWebsocket)
	a.wsEngine = nbhttp.NewEngine(nbhttp.Config{
		Network:                 "tcp",
		Addrs:                   []string{"0.0.0.0:8080"},
		MaxLoad:                 1000000,
		ReleaseWebsocketPayload: true,
		Handler:                 mux,
	})

	a.kWriter = &kafka.Writer{
		Addr:     kafka.TCP(a.kafkaBrokerURL),
		Topic:    a.kafkaTopic,
		Balancer: &kafka.LeastBytes{}, // 依流量負載均衡分配至各 Partition (若需保證同 Key 順序請改用 &kafka.Hash{})

		// --- 核心效能調優參數 ---
		Async:                  false,                 // 【關鍵】開啟完全非同步模式，WriteMessages 不會阻塞等待 Broker 回應
		BatchSize:              1000,                  // 累積滿 1000 筆訊息才發送一次網路請求 (預設 100)
		BatchBytes:             1024 * 1024,           // 或批次總大小達 1MB 即發送 (預設 1MB)
		BatchTimeout:           10 * time.Millisecond, // 最多等待 10ms，時間到即使未滿 BatchSize 也會強制發送 (預設 1s，高併發下調低可降低延遲)
		Compression:            kafka.Snappy,          // 啟用 Snappy 壓縮 (CPU 開銷極低且大幅減少網路 I/O)
		RequiredAcks:           kafka.RequireOne,      // 只需 Leader 寫入成功即確認 (兼顧效能與基本可靠性；追求極致吞吐可用 RequireNone),
		AllowAutoTopicCreation: true,
	}
}

func (a *Application) writeV1DeleteSCell() error {
	msg := kafka.Message{
		Key:   []byte(""),
		Value: a.v1DeleteSCell(),
	}
	return a.kWriter.WriteMessages(a.parent, msg)
}

func (a *Application) v1DeleteSCell() []byte {
	payload := internal.CellPayload{
		Name: a.name,
		Num:  -1,
	}
	payloadBytes, _ := json.Marshal(payload)
	eventId, _ := uuid.NewV7()
	qe := internal.QueueEvent{
		Type:    internal.V1CreateSCell,
		EventId: eventId.String(),
		Payload: payloadBytes,
	}
	vBytes, _ := json.Marshal(qe)

	return vBytes
}

func (a *Application) writeV1CreateSCell() error {
	msg := kafka.Message{
		Key:   []byte(""),
		Value: a.v1CreateSCell(),
	}
	return a.kWriter.WriteMessages(a.parent, msg)
}

func (a *Application) v1CreateSCell() []byte {
	payload := internal.CellPayload{
		Name: a.name,
		Num:  1,
	}
	payloadBytes, _ := json.Marshal(payload)
	eventId, _ := uuid.NewV7()
	qe := internal.QueueEvent{
		Type:    internal.V1CreateSCell,
		EventId: eventId.String(),
		Payload: payloadBytes,
	}
	vBytes, _ := json.Marshal(qe)

	return vBytes
}

func (a *Application) writeV1CreateBCellMsg() error {
	msg := kafka.Message{
		Key:   []byte(""),
		Value: a.v1CreateBCellMsg(),
	}

	const maxRetries = 3
	var err error

	for i := 0; i <= maxRetries; i++ {
		err = a.kWriter.WriteMessages(a.parent, msg)
		if err == nil {
			return nil
		}

		// 若已達最大重試次數，直接跳出回傳最後一次的 error
		if i == maxRetries {
			break
		}

		// 每次重試前稍作等待（例如 100ms, 200ms, 300ms），同時監聽 context 是否已取消
		select {
		case <-a.parent.Done():
			return a.parent.Err()
		case <-time.After(time.Duration(i+1) * 1 * time.Second):
		}
	}

	return fmt.Errorf("failed to write kafka message after %d retries: %w", maxRetries, err)
}

func (a *Application) v1CreateBCellMsg() []byte {
	payload := internal.CellPayload{
		Name: a.name,
		Num:  0,
	}
	payloadBytes, _ := json.Marshal(payload)
	eventId, _ := uuid.NewV7()
	qe := internal.QueueEvent{
		Type:    internal.V1CreateBCell,
		EventId: eventId.String(),
		Payload: payloadBytes,
	}
	vBytes, _ := json.Marshal(qe)

	return vBytes
}

func (a *Application) writeV1DeleteBCellMsg() error {
	msg := kafka.Message{
		Key:   []byte(""),
		Value: a.v1DeleteBCellMsg(),
	}
	return a.kWriter.WriteMessages(context.Background(), msg)
}

func (a *Application) v1DeleteBCellMsg() []byte {
	payload := internal.CellPayload{
		Name: a.name,
		Num:  0,
	}
	payloadBytes, _ := json.Marshal(payload)
	eventId, _ := uuid.NewV7()
	qe := internal.QueueEvent{
		Type:    internal.V1DeleteBCell,
		EventId: eventId.String(),
		Payload: payloadBytes,
	}
	vBytes, _ := json.Marshal(qe)

	return vBytes
}

func (a *Application) RunWs() {
	err := a.wsEngine.Start()
	if err != nil {
		log.Fatalln("nbio.Start failed:", err)
		return
	}

	err = a.writeV1CreateBCellMsg()
	if err != nil {
		log.Fatalf("write queue event failed: %v\n", err)
	}

	<-a.parent.Done()
	log.Println("receive stop signal")

	ctx, cancel := context.WithTimeout(context.Background(), time.Second*3)
	defer cancel()

	a.wsEngine.Shutdown(ctx)
	a.writeV1DeleteBCellMsg()
}

func (a *Application) Stop() {
	a.kWriter.Close()
}

func main() {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	serverName := os.Getenv("SERVER_NAME")
	kafkaBrokerURL := os.Getenv("KAFKA_BROKER_URL")
	kafkaTopic := os.Getenv("KAFKA_TOPIC")
	if serverName == "" || kafkaBrokerURL == "" || kafkaTopic == "" {
		log.Fatalln("SERVER_NAME, KAFKA_BROKER_URL, KAFKA_TOPIC must be set")
	}
	app := NewApplication(ctx, serverName, kafkaBrokerURL, kafkaTopic)
	app.Init()
	var wg sync.WaitGroup
	wg.Go(func() {
		app.RunWs()
	})

	<-ctx.Done()
	cancel()
	log.Println("wait other processes")
	wg.Wait()
	app.Stop()
}
