package main

import (
	"cells/internal"
	"context"
	_ "embed"
	"encoding/json"
	"errors"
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
	"github.com/redis/go-redis/v9"
	"github.com/segmentio/kafka-go"
)

//go:embed cells3d.html
var cells3dHTML []byte

type WebsocketReq struct {
	Type internal.EventType `json:"type"`
}

type WebsocketResp struct {
	Type    internal.EventType `json:"type"`
	Payload json.RawMessage    `json:"payload"`
}

type InitialCellsMsg struct {
	Cells           []string `json:"cells"`
	EventId         string   `json:"eventId"`
	ConsumeSequence string   `json:"consumeSequence"`
}

type ConsumedEvent struct {
	internal.QueueEvent
	ConsumeSequence string `json:"consumeSequence"`
}

type Config struct {
	KafkaBrokerURL          string
	KafkaConsumerGroup      string
	KafkaTopic              string
	RedisAddr               string
	RedisCellsHashKey       string
	RedisEventIdKey         string
	RedisConsumeSequenceKey string
}

type Application struct {
	parent   context.Context
	conns    map[*websocket.Conn]struct{}
	upgrader *websocket.Upgrader
	rdb      *redis.Client
	config   Config
	sync.Mutex
}

func NewApplication(ctx context.Context, config Config) *Application {
	app := &Application{
		parent: ctx,
		conns:  make(map[*websocket.Conn]struct{}),
		config: config,
	}
	app.upgrader = func() *websocket.Upgrader {
		u := websocket.NewUpgrader()
		u.CheckOrigin = func(r *http.Request) bool {
			return true
		}
		u.OnOpen(func(c *websocket.Conn) {
			app.Lock()
			app.conns[c] = struct{}{}
			app.Unlock()
			log.Println("OnOpen:", c.RemoteAddr().String())
		})
		u.OnMessage(func(c *websocket.Conn, messageType websocket.MessageType, data []byte) {
			var req WebsocketReq
			err := json.Unmarshal(data, &req)
			if err != nil {
				log.Println("json.Unmarshal error:", err)
				return
			}
			switch req.Type {
			case internal.V1InitialCells:
				log.Println("mt:", messageType, "data:", string(data))
				log.Println("收到 V1InitialCells 訊息，準備處理...")
				var resp WebsocketResp
				resp.Type = internal.V1InitialCells
				resp.Payload = app.ProcessV1InitialCells()
				respData, err := json.Marshal(resp)
				if err != nil {
					log.Println("json.Marshal error:", err)
					return
				}
				err = c.WriteMessage(websocket.TextMessage, respData)
				if err != nil {
					log.Println("WriteMessage error:", err)
					return
				}
			case internal.Ping:
				// log.Println("收到 Ping 訊息，準備處理...")
			default:
				log.Println("收到未知訊息類型:", req.Type)
				return
			}
		})
		u.OnClose(func(c *websocket.Conn, err error) {
			app.Lock()
			delete(app.conns, c)
			app.Unlock()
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

func (a *Application) RunWs() {
	mux := &http.ServeMux{}
	mux.HandleFunc("/echo", a.onWebsocket)
	mux.HandleFunc("/cells3d", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/cells3d" {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.Write(cells3dHTML)
	})
	engine := nbhttp.NewEngine(nbhttp.Config{
		Network:                 "tcp",
		Addrs:                   []string{"0.0.0.0:8080"},
		MaxLoad:                 1000000,
		ReleaseWebsocketPayload: true,
		Handler:                 mux,
	})

	err := engine.Start()
	if err != nil {
		log.Println("nbio.Start failed:", err)
		return
	}

	<-a.parent.Done()
	log.Println("receive stop signal")

	ctx, cancel := context.WithTimeout(context.Background(), time.Second*3)
	defer cancel()
	engine.Shutdown(ctx)
}

var errInvalidEvent = errors.New("invalid Kafka event")

func (a *Application) processMessage(m kafka.Message) ([]byte, error) {
	var e internal.QueueEvent
	if err := json.Unmarshal(m.Value, &e); err != nil {
		return nil, fmt.Errorf("%w: %v", errInvalidEvent, err)
	}

	var script *redis.Script
	switch e.Type {
	case internal.V1CreateBCell:
		script = internal.SetSingleCellCountAndEventScript
	case internal.V1CreateSCell:
		script = internal.UpdateSingleCellAndEventScript
	case internal.V1DeleteBCell:
		script = internal.DelSingleCellCountAndEventScript
	default:
		log.Printf("Unknown event type (Offset: %v): %s", m.Offset, e.Type)
		return nil, nil
	}

	eventID, err := uuid.Parse(e.EventId)
	if err != nil || eventID.Version() != 7 {
		return nil, fmt.Errorf("%w: invalid UUIDv7 event ID %q", errInvalidEvent, e.EventId)
	}

	var payload internal.CellPayload
	if err := json.Unmarshal(e.Payload, &payload); err != nil {
		return nil, fmt.Errorf("%w: %v", errInvalidEvent, err)
	}

	sequence, err := uuid.NewV7()
	if err != nil {
		return nil, err
	}
	consumed := ConsumedEvent{QueueEvent: e, ConsumeSequence: sequence.String()}
	broadcast, err := json.Marshal(consumed)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", errInvalidEvent, err)
	}

	keys := []string{
		a.config.RedisCellsHashKey,
		a.config.RedisEventIdKey,
		a.config.RedisConsumeSequenceKey,
	}
	if err := script.Run(a.parent, a.rdb, keys,
		eventID.String(), consumed.ConsumeSequence, payload.Name, payload.Num,
	).Err(); err != nil {
		return nil, err
	}
	return broadcast, nil
}

func (a *Application) RunConsumer() {
	r := kafka.NewReader(kafka.ReaderConfig{
		Brokers:  []string{a.config.KafkaBrokerURL},
		GroupID:  a.config.KafkaConsumerGroup,
		Topic:    a.config.KafkaTopic,
		MaxBytes: 1,
	})
	defer func() {
		if err := r.Close(); err != nil {
			log.Fatal("failed to close reader:", err)
		}
	}()

	log.Println("開始監聽 Kafka 訊息（手動 Commit 模式）...")

	for {
		// 1. 改用 FetchMessage 讀取訊息（此時還不會 Commit Offset）
		m, err := r.FetchMessage(a.parent)
		if err != nil {
			if errors.Is(err, context.Canceled) {
				log.Println("收到停止訊號，準備關閉 Reader...")
				break
			}
			log.Printf("讀取訊息發生錯誤: %v，2 秒後重試...\n", err)
			time.Sleep(2 * time.Second)
			continue
		}

		// 2. 在這裡執行你的業務邏輯（例如：寫入 DB、呼叫 API）
		log.Printf("message at topic/partition/offset %v/%v/%v: %s = %s\n",
			m.Topic, m.Partition, m.Offset, string(m.Key), string(m.Value))

		var broadcast []byte
		for {
			broadcast, err = a.processMessage(m)
			if err == nil {
				break
			}
			log.Printf("處理訊息失敗 (Offset: %v): %v\n", m.Offset, err)
			if errors.Is(err, errInvalidEvent) {
				break
			}
			select {
			case <-a.parent.Done():
				return
			case <-time.After(time.Second):
			}
		}

		// 3. 業務邏輯確認成功後，才手動呼叫 CommitMessages 提交 Offset
		// 這裡建議使用 context.Background()，避免程式剛好在關閉瞬間導致最後一筆處理完卻 Commit 失敗
		if err := r.CommitMessages(context.Background(), m); err != nil {
			log.Printf("Commit 失敗 (Offset: %v): %v\n", m.Offset, err)
		}
		if broadcast != nil {
			a.BroadcastMsg(broadcast)
		}
	}

	log.Println("程式已安全結束")
}

func (a *Application) BroadcastMsg(v []byte) {
	a.Lock()
	for c := range a.conns {
		c.WriteMessage(websocket.TextMessage, v)
	}
	a.Unlock()
}

func (a *Application) Init() {
	a.rdb = redis.NewClient(&redis.Options{
		Addr: a.config.RedisAddr,
	})
}

func (a *Application) ProcessV1InitialCells() json.RawMessage {
	var getCellsAndEventScript = redis.NewScript(`
	local cells = redis.call('HGETALL', KEYS[1])
	local eventId = redis.call('GET', KEYS[2])
	local sequence = redis.call('GET', KEYS[3])
	return {cells, eventId, sequence}
`)
	keys := []string{a.config.RedisCellsHashKey, a.config.RedisEventIdKey, a.config.RedisConsumeSequenceKey}
	res, err := getCellsAndEventScript.Run(context.Background(), a.rdb, keys).Result()
	if err != nil {
		log.Fatalf("執行 Lua 腳本失敗: %v", err)
	}
	initialCellsMsg := InitialCellsMsg{
		Cells: []string{},
	}
	results, ok := res.([]interface{})
	if !ok || len(results) != 3 {
		log.Fatalf("非預期的回傳格式: %T", res)
	}

	rawCells, ok := results[0].([]interface{})
	if !ok {
		log.Fatalf("cells 格式錯誤: %T", results[0])
	}
	cellsMap := make(map[string]string, len(rawCells)/2)
	for i := 0; i < len(rawCells); i += 2 {
		k := fmt.Sprint(rawCells[i])
		v := fmt.Sprint(rawCells[i+1])
		cellsMap[k] = v
		initialCellsMsg.Cells = append(initialCellsMsg.Cells, fmt.Sprintf("%s:%s", k, v))
	}

	if results[1] != nil {
		initialCellsMsg.EventId = fmt.Sprint(results[1])
	}
	if results[2] != nil {
		initialCellsMsg.ConsumeSequence = fmt.Sprint(results[2])
	}
	jsonData, err := json.Marshal(initialCellsMsg)
	if err != nil {
		log.Fatalf("JSON 序列化失敗: %v", err)
	}
	log.Printf("Initial Cells Message: %s\n", jsonData)

	return jsonData
}

func (a *Application) Stop() {
	a.rdb.Close()
}

func main() {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	consumeSequenceKey := os.Getenv("REDIS_CONSUME_SEQUENCE_KEY")
	if consumeSequenceKey == "" {
		consumeSequenceKey = "consume-sequence"
	}
	app := NewApplication(ctx, Config{
		KafkaBrokerURL:          os.Getenv("KAFKA_BROKER_URL"),
		KafkaConsumerGroup:      os.Getenv("KAFKA_CONSUMER_GROUP"),
		KafkaTopic:              os.Getenv("KAFKA_TOPIC"),
		RedisCellsHashKey:       os.Getenv("REDIS_CELLS_HASH_KEY"),
		RedisEventIdKey:         os.Getenv("REDIS_EVENT_ID_KEY"),
		RedisConsumeSequenceKey: consumeSequenceKey,
		RedisAddr:               os.Getenv("REDIS_ADDR"),
	})
	if app.config.KafkaBrokerURL == "" ||
		app.config.KafkaConsumerGroup == "" ||
		app.config.KafkaTopic == "" ||
		app.config.RedisCellsHashKey == "" ||
		app.config.RedisEventIdKey == "" ||
		app.config.RedisAddr == "" {
		log.Fatalln("all environment variables must be set")
	}
	app.Init()
	var wg sync.WaitGroup
	wg.Go(func() {
		app.RunWs()
	})
	wg.Go(func() {
		app.RunConsumer()
	})

	<-ctx.Done()
	cancel()
	log.Println("wait other processes")
	wg.Wait()
	app.Stop()
}
