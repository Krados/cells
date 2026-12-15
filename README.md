# Cells

Cells 是一個用 3D 場景觀察 WebSocket 連線的 Go 專案。畫面中的大細胞代表 WebSocket 伺服器，小細胞代表連到該伺服器的客戶端。啟動或正常關閉伺服器，以及建立或中斷客戶端連線，都會反映在畫面上。

## 快速開始

準備可執行 Linux 容器的 Docker、GNU Make，以及提供 `sh` 和 `seq` 的環境。在 Windows 上可使用 WSL，並啟用 Docker Desktop 的 WSL 整合。請在專案根目錄執行下列指令。

```sh
docker network create big_net_1m
make docker-images
make run-all-container
```

若 `big_net_1m` 已存在，直接從 `make docker-images` 開始。啟動後開啟 [3D 展示頁](http://localhost:8080/cells3d)，即可看到三個大細胞。頁面從 CDN 載入 Three.js，並連線至 `ws://localhost:8080/echo` 接收更新。

### 模擬客戶端

可以先啟動一個容器建立少量連線，確認畫面會新增小細胞。

```sh
docker run --rm --network big_net_1m -e SERVER_HOST=nginx:80 -e CONN=10 cellclient
```

按 `Ctrl+C` 結束後，畫面上的連線數會隨之下降。若要進行高併發測試，可執行 `make run-simulated-client`。此目標會啟動三個容器，每個容器設定建立 2,000 條連線，合計目標為 6,000 條。

### 停止服務

若有透過 `make run-simulated-client` 啟動客戶端，先執行 `make remove-simulated-client`。接著執行 `make remove-all-container` 停止並移除 Nginx、WebSocket 伺服器、Hub、Redis 與 Kafka 容器。Makefile 未替 Redis 和 Kafka 掛載持久化資料卷，移除後重新啟動會以新的狀態開始。

## 架構

1. 模擬客戶端透過 Nginx 的 `/echo` 連入三個 WebSocket 伺服器之一。Nginx 在主機對外開放 `8090`。
2. 伺服器以 Kafka 的 `queue-event` 主題發布啟動、正常關閉以及客戶端連線數增減的事件。
3. Hub 消費 Kafka 事件，把各伺服器的連線數與最近處理的事件 ID 存入 Redis，並透過 WebSocket 廣播更新。
4. 瀏覽器連到 Hub 時會先收到由 Redis 讀出的狀態快照，之後根據事件更新 Three.js 場景。

| 路徑 | 用途 |
| --- | --- |
| `cmd/server/` | WebSocket 伺服器，以 nbio 處理連線並發布 Kafka 事件 |
| `cmd/client/` | 模擬客戶端，以 Gorilla WebSocket 維持連線，支援自動重連 |
| `cmd/hub/` | Kafka 消費者、Redis 狀態更新、WebSocket 廣播與內嵌的 3D 頁面 |
| `cmd/lb/` | Nginx 負載平衡與 WebSocket 反向代理設定 |
| `internal/` | 共用事件型別與更新 Redis 狀態的 Lua 腳本 |

## 環境變數

| 元件 | 變數 | 說明 |
| --- | --- | --- |
| Server | `SERVER_NAME` | 伺服器識別名稱，例如 `cellws1` |
| Server、Hub | `KAFKA_BROKER_URL` | Kafka 位址，容器內使用 `broker:9092` |
| Server、Hub | `KAFKA_TOPIC` | Kafka 主題，Makefile 使用 `queue-event` |
| Hub | `KAFKA_CONSUMER_GROUP` | Kafka 消費者群組，Makefile 使用 `cellhub-group` |
| Hub | `REDIS_ADDR` | Redis 位址，容器內使用 `redis:6379` |
| Hub | `REDIS_CELLS_HASH_KEY` | 儲存各伺服器連線數的 Redis Hash，Makefile 使用 `cells:count` |
| Hub | `REDIS_EVENT_ID_KEY` | 儲存最近處理的事件 ID，Makefile 使用 `cell:eventId` |
| Hub | `REDIS_CONSUME_SEQUENCE_KEY` | 選填，預設為 `consume-sequence`。儲存 Hub 依消費順序產生的 UUIDv7，供 Redis 更新與 WebSocket 快照比較。 |
| Client | `SERVER_HOST` | 必填，可傳入 `nginx:80` 或完整 WebSocket URL |
| Client | `WS_PATH` | 若 `SERVER_HOST` 未指定路徑或路徑為 `/`，使用此值，預設為 `/echo` |
| Client | `CONN` | 目標連線數，必須為正整數，預設為 `1` |

## 本機編譯

安裝 Go 1.26.0 或相容版本後，可在專案根目錄檢查所有 Go 套件是否能編譯。

```sh
go build ./...
```
