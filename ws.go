package main

import (
        "encoding/json"
        "log"
        "net/http"
        "sync"
        "time"

        "github.com/gin-gonic/gin"
        "github.com/gorilla/websocket"
)

var wsUpgrader = websocket.Upgrader{
        ReadBufferSize:  1024,
        WriteBufferSize: 4096,
        CheckOrigin:     func(r *http.Request) bool { return true },
}

// WSClient owns a buffered send channel drained by a single write goroutine.
// All WebSocket writes are serialised through this channel so the HSM read
// loop (and any other goroutine) can enqueue messages without blocking.
//   - nil  → send a protocol-level WebSocket Ping frame
//   - []byte → send as a Text frame
type WSClient struct {
        conn *websocket.Conn
        send chan []byte // nil sentinel = WS ping; non-nil = text message
}

var wsClients = struct {
        sync.RWMutex
        m map[string][]*WSClient
}{m: make(map[string][]*WSClient)}

func addWSClient(traderID string, client *WSClient) {
        wsClients.Lock()
        wsClients.m[traderID] = append(wsClients.m[traderID], client)
        wsClients.Unlock()
}

func removeWSClient(traderID string, client *WSClient) {
        wsClients.Lock()
        clients := wsClients.m[traderID]
        var remaining []*WSClient
        for _, c := range clients {
                if c != client {
                        remaining = append(remaining, c)
                }
        }
        wsClients.m[traderID] = remaining
        wsClients.Unlock()
}

// broadcastToUser marshals msg and enqueues it on every connected client's
// send channel.  Non-blocking: if a client's channel is full the message is
// dropped for that client (it will catch up on the next tick / poll).
func broadcastToUser(traderID string, msg map[string]interface{}) {
        data, err := json.Marshal(msg)
        if err != nil {
                return
        }

        wsClients.RLock()
        clients := append([]*WSClient{}, wsClients.m[traderID]...)
        wsClients.RUnlock()

        for _, c := range clients {
                select {
                case c.send <- data:
                default:
                        // Channel full — client is too slow; skip this tick rather than block.
                }
        }
}

func handleWebSocket(c *gin.Context) {
        _, sd := getSession(c)
        if sd == nil || sd.TraderID == "" {
                c.JSON(http.StatusUnauthorized, gin.H{"error": "unauthorized"})
                return
        }
        traderID := sd.TraderID

        conn, err := wsUpgrader.Upgrade(c.Writer, c.Request, nil)
        if err != nil {
                log.Printf("WS upgrade error: %v", err)
                return
        }

        // Buffered at 256: enough to absorb bursts of LTP ticks without dropping.
        client := &WSClient{
                conn: conn,
                send: make(chan []byte, 256),
        }
        addWSClient(traderID, client)

        defer func() {
                removeWSClient(traderID, client)
                close(client.send) // signals the write goroutine to exit
        }()

        // Single write goroutine — gorilla/websocket forbids concurrent writers.
        writeDone := make(chan struct{})
        go func() {
                defer close(writeDone)
                for data := range client.send {
                        var werr error
                        if data == nil {
                                werr = conn.WriteMessage(websocket.PingMessage, nil)
                        } else {
                                werr = conn.WriteMessage(websocket.TextMessage, data)
                        }
                        if werr != nil {
                                conn.Close()
                                return
                        }
                }
                conn.Close()
        }()

        conn.SetReadDeadline(time.Now().Add(60 * time.Second))
        conn.SetPongHandler(func(string) error {
                conn.SetReadDeadline(time.Now().Add(60 * time.Second))
                return nil
        })

        // Ping ticker: send via the channel so it's serialised with other writes.
        //
        // BUG FIX — two problems with the old "for range pingTicker.C" approach:
        //   1. ticker.Stop() does NOT close the channel, so the goroutine blocks
        //      forever on the stopped channel → goroutine leak every disconnection.
        //   2. If a tick fires between Stop() and close(client.send), the goroutine
        //      enters "case client.send <- nil:" on a closed channel → panic.
        //
        // Fix: use a dedicated pingStop channel, registered as a defer *before*
        // close(client.send) (LIFO order), so the goroutine exits cleanly first.
        pingTicker := time.NewTicker(25 * time.Second)
        defer pingTicker.Stop()
        pingStop := make(chan struct{})
        defer close(pingStop) // runs before close(client.send) due to LIFO

        go func() {
                for {
                        select {
                        case <-pingTicker.C:
                                select {
                                case client.send <- nil: // nil = send WS ping frame
                                default:
                                }
                        case <-pingStop:
                                return
                        }
                }
        }()

        // Read loop — only purpose is to receive "ping" text and update deadlines.
        for {
                _, msg, err := conn.ReadMessage()
                if err != nil {
                        break
                }
                conn.SetReadDeadline(time.Now().Add(60 * time.Second))
                if string(msg) == "ping" {
                        select {
                        case client.send <- []byte("pong"):
                        default:
                        }
                }
        }

        <-writeDone
}
