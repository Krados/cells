// WebSocket 壓測 / 連線客戶端
//
// 環境變數:
//
//	SERVER_HOST  目標地址，例如 localhost:8080 或 ws://127.0.0.1:8080/ws
//	             (未帶路徑時自動使用 WS_PATH，預設 /echo)
//	CONN         要開啟的連接數 (預設 1)
//	WS_PATH      (選用) SERVER_HOST 未帶路徑時使用的路徑，預設 /echo
//
// 執行:
//
//	go mod init wsclient && go mod tidy
//	SERVER_HOST=ws://127.0.0.1:8080/ws CONN=10 go run main.go
package main

import (
	"context"
	"fmt"
	"io"
	"log"
	"math/rand"
	"net/url"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/gorilla/websocket"
)

// 全域統計 (用來判斷是少數連線反覆斷線，還是全面性問題)
var (
	connected  atomic.Int64 // 目前連線中的數量
	reconnects atomic.Int64 // 累計重連次數
	received   atomic.Int64 // 累計收到的訊息數
)

const (
	pingInterval     = 10 * time.Second // 定時發送 PING 的間隔
	writeWait        = 5 * time.Second  // 寫入逾時
	pongWait         = 30 * time.Second // 超過此時間沒收到任何回應視為斷線
	handshakeTimeout = 10 * time.Second // 連線握手逾時
	minBackoff       = 1 * time.Second  // 重連最小等待
	maxBackoff       = 30 * time.Second // 重連最大等待
	stableDuration   = 10 * time.Second // 連線維持超過此時間，重連退避歸零
	startStagger     = 1 * time.Millisecond
	pingLogEvery     = 10 // 每發送幾次 PING 才輸出一次 log
)

func main() {
	target, conns, err := loadConfig()
	if err != nil {
		log.Fatalf("設定錯誤: %v", err)
	}
	log.Printf("目標=%s 連接數=%d", target, conns)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	// 定時輸出統計，取代逐條連線的 log
	go func() {
		t := time.NewTicker(10 * time.Second)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
				log.Printf("[stats] 連線中=%d/%d 累計重連=%d 累計收到訊息=%d",
					connected.Load(), conns, reconnects.Load(), received.Load())
			}
		}
	}()

	var wg sync.WaitGroup
	for i := 1; i <= conns; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			runClient(ctx, id, target)
		}(i)

		// 錯開連線時間，避免瞬間大量握手
		select {
		case <-ctx.Done():
		case <-time.After(startStagger):
		}
	}

	<-ctx.Done()
	log.Println("收到結束訊號，正在關閉所有連線...")
	wg.Wait()
	log.Println("已全部關閉")
}

// loadConfig 讀取並驗證環境變數。
func loadConfig() (string, int, error) {
	host := strings.TrimSpace(os.Getenv("SERVER_HOST"))
	if host == "" {
		return "", 0, fmt.Errorf("必須設定環境變數 SERVER_HOST")
	}
	// 若未帶 scheme，預設使用 ws://
	if !strings.Contains(host, "://") {
		host = "ws://" + host
	}
	u, err := url.Parse(host)
	if err != nil {
		return "", 0, fmt.Errorf("SERVER_HOST 格式錯誤: %w", err)
	}
	switch u.Scheme {
	case "http":
		u.Scheme = "ws"
	case "https":
		u.Scheme = "wss"
	case "ws", "wss":
	default:
		return "", 0, fmt.Errorf("不支援的 scheme: %s", u.Scheme)
	}

	// SERVER_HOST 沒帶路徑時，補上預設路徑 (可用 WS_PATH 覆寫)
	if u.Path == "" || u.Path == "/" {
		path := strings.TrimSpace(os.Getenv("WS_PATH"))
		if path == "" {
			path = "/echo"
		}
		if !strings.HasPrefix(path, "/") {
			path = "/" + path
		}
		u.Path = path
	}

	conns := 1
	if s := strings.TrimSpace(os.Getenv("CONN")); s != "" {
		conns, err = strconv.Atoi(s)
		if err != nil || conns < 1 {
			return "", 0, fmt.Errorf("CONN 必須是大於 0 的整數，目前為 %q", s)
		}
	}
	return u.String(), conns, nil
}

// runClient 維持單一客戶端：斷線後以指數退避 + 抖動自動重連，直到 ctx 結束。
func runClient(ctx context.Context, id int, target string) {
	backoff := minBackoff

	for ctx.Err() == nil {
		start := time.Now()
		err := session(ctx, id, target)
		if ctx.Err() != nil {
			return
		}

		// 連線穩定一段時間後才斷線，視為新的故障，退避歸零
		if time.Since(start) >= stableDuration {
			backoff = minBackoff
		}

		wait := backoff + time.Duration(rand.Int63n(int64(backoff)/2+1))
		reconnects.Add(1)
		log.Printf("[client %d] 連線中斷 (存活 %s): %v，%s 後重連",
			id, time.Since(start).Round(time.Millisecond), err, wait.Round(time.Millisecond))

		select {
		case <-ctx.Done():
			return
		case <-time.After(wait):
		}

		backoff *= 2
		if backoff > maxBackoff {
			backoff = maxBackoff
		}
	}
}

// session 建立一次連線並運作到斷線或 ctx 結束。
func session(ctx context.Context, id int, target string) error {
	dialer := websocket.Dialer{
		Proxy:            websocket.DefaultDialer.Proxy,
		HandshakeTimeout: handshakeTimeout,
	}

	conn, resp, err := dialer.DialContext(ctx, target, nil)
	if err != nil {
		if resp != nil {
			body, _ := io.ReadAll(io.LimitReader(resp.Body, 200))
			resp.Body.Close()
			return fmt.Errorf("連線失敗: %w (HTTP %s, body=%q)", err, resp.Status, strings.TrimSpace(string(body)))
		}
		return fmt.Errorf("連線失敗: %w", err)
	}
	defer conn.Close()
	connected.Add(1)
	defer connected.Add(-1)

	// 任何收到的資料或 Pong 都會延長讀取期限
	_ = conn.SetReadDeadline(time.Now().Add(pongWait))
	conn.SetPongHandler(func(string) error {
		return conn.SetReadDeadline(time.Now().Add(pongWait))
	})

	// 讀取 goroutine：處理伺服器訊息，出錯代表連線已斷
	readErr := make(chan error, 1)
	go func() {
		for {
			_, _, err := conn.ReadMessage()
			if err != nil {
				readErr <- err
				return
			}
			_ = conn.SetReadDeadline(time.Now().Add(pongWait))
			received.Add(1) // 只計數，不逐則 log，避免大量連線時 log 鎖造成讀取卡住
		}
	}()

	ticker := time.NewTicker(pingInterval)
	defer ticker.Stop()

	pingCount := 0 // 本次連線已發送的 PING 次數

	for {
		select {
		case <-ctx.Done():
			// 正常關閉：送出 Close frame
			_ = conn.WriteControl(
				websocket.CloseMessage,
				websocket.FormatCloseMessage(websocket.CloseNormalClosure, "client shutdown"),
				time.Now().Add(writeWait),
			)
			return nil

		case err := <-readErr:
			return fmt.Errorf("讀取錯誤: %w", err)

		case <-ticker.C:
			// 送出 WebSocket PING 控制幀 (WriteControl 可與其他寫入並行安全呼叫)
			if err := conn.WriteControl(websocket.PingMessage, []byte("PING"), time.Now().Add(writeWait)); err != nil {
				return fmt.Errorf("發送 PING 失敗: %w", err)
			}
			pingCount++
			if pingCount%pingLogEvery == 0 {
				log.Printf("[client %d] 已發送 PING (累計 %d 次)", id, pingCount)
			}
		}
	}
}
