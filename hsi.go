package main

import (
        "context"
        "encoding/json"
        "fmt"
        "log"
        "strings"
        "time"

        "github.com/gorilla/websocket"
)

// hsiLoop manages the Order & Position Streaming WebSocket connection to
// wss://<baseurl>/realtime.  It pushes order lifecycle events and position
// fill updates to the frontend in real-time, eliminating REST polling for
// both order status and position P&L after a trade.
func hsiLoop(ctx context.Context, traderID string) {
        retry := 0
        for {
                select {
                case <-ctx.Done():
                        log.Printf("[%s] HSI stopped", traderID)
                        return
                default:
                }

                ks := getKotakSession(traderID)
                if ks == nil || !ks.isLoggedIn() {
                        return
                }

                err := runHSIConn(ctx, traderID, ks)
                if err == nil || ctx.Err() != nil {
                        return
                }

                retry++
                wait := time.Duration(retry*5) * time.Second
                if wait > 60*time.Second {
                        wait = 60 * time.Second
                }
                if retry > 10 {
                        log.Printf("[%s] HSI giving up after 10 retries", traderID)
                        return
                }

                log.Printf("[%s] HSI disconnected (%v), retry %d in %v", traderID, err, retry, wait)

                select {
                case <-ctx.Done():
                        return
                case <-time.After(wait):
                }
        }
}

func runHSIConn(ctx context.Context, traderID string, ks *KotakSession) error {
        ks.mu.RLock()
        baseURL := ks.BaseURL
        token := ks.SessionToken
        sid := ks.SessionSid
        ks.mu.RUnlock()

        if baseURL == "" || token == "" || sid == "" {
                return fmt.Errorf("missing session fields for HSI")
        }

        // Convert https:// → wss:// (or http:// → ws://) per Kotak docs.
        wsURL := strings.Replace(baseURL, "https://", "wss://", 1)
        wsURL = strings.Replace(wsURL, "http://", "ws://", 1)
        wsURL += "/realtime"

        dialer := websocket.Dialer{
                HandshakeTimeout: 10 * time.Second,
        }

        conn, _, err := dialer.DialContext(ctx, wsURL, nil)
        if err != nil {
                return fmt.Errorf("HSI dial %s: %w", wsURL, err)
        }
        defer conn.Close()

        // Auth must be sent as a raw non-JSON string immediately on open.
        authMsg := fmt.Sprintf("{type:cn,Authorization:%s,Sid:%s,src:WEB}", token, sid)
        if err := conn.WriteMessage(websocket.TextMessage, []byte(authMsg)); err != nil {
                return fmt.Errorf("HSI auth write: %w", err)
        }

        log.Printf("[%s] HSI connected: %s", traderID, wsURL)

        // FIX: prevent 90-second idle reconnects.
        // When no order events arrive the read deadline would fire and force a
        // reconnect. A Pong response from the server resets the deadline, so we
        // send a Ping every 30s to keep the connection alive even during quiet
        // trading periods.  The pong handler just resets the deadline; it does
        // not touch the read loop, so there is no risk of P&L stalls.
        conn.SetPongHandler(func(string) error {
                return conn.SetReadDeadline(time.Now().Add(90 * time.Second))
        })

        connDone := make(chan struct{})
        hbDone := make(chan struct{})

        // Close conn when ctx is cancelled so ReadMessage unblocks immediately.
        go func() {
                select {
                case <-ctx.Done():
                        conn.Close()
                case <-connDone:
                }
        }()

        // Heartbeat: ping every 30s. One writer goroutine, started after the
        // initial auth write completed, so no concurrent write contention.
        go func() {
                defer close(hbDone)
                ticker := time.NewTicker(30 * time.Second)
                defer ticker.Stop()
                for {
                        select {
                        case <-ctx.Done():
                                return
                        case <-connDone:
                                return
                        case <-ticker.C:
                                if err := conn.WriteMessage(websocket.PingMessage, nil); err != nil {
                                        return
                                }
                        }
                }
        }()

        var readErr error
        for {
                select {
                case <-ctx.Done():
                        close(connDone)
                        <-hbDone
                        return nil
                default:
                }

                if err := conn.SetReadDeadline(time.Now().Add(90 * time.Second)); err != nil {
                        readErr = err
                        break
                }

                _, raw, err := conn.ReadMessage()
                if err != nil {
                        readErr = err
                        break
                }

                var msg map[string]interface{}
                if err := json.Unmarshal(raw, &msg); err != nil {
                        continue
                }

                switch getString(msg["type"]) {
                case "cn":
                        log.Printf("[%s] HSI auth ack: %s", traderID, getString(msg["msg"]))

                case "order":
                        data, ok := msg["data"].(map[string]interface{})
                        if !ok {
                                continue
                        }
                        ordSt := getString(data["ordSt"])
                        nOrdNo := getString(data["nOrdNo"])
                        log.Printf("[%s] HSI order %s → %s", traderID, nOrdNo, ordSt)

                        broadcastToUser(traderID, map[string]interface{}{
                                "type": "order_update",
                                "data": data,
                        })

                case "position":
                        data, ok := msg["data"].(map[string]interface{})
                        if !ok {
                                continue
                        }

                        // Push the updated position fields to the frontend so P&L
                        // recalculates immediately on fill without a REST roundtrip.
                        broadcastToUser(traderID, map[string]interface{}{
                                "type": "pos_update",
                                "data": data,
                        })
                }
        }
        // Loop exited via break (read or deadline error). Signal both goroutines
        // to stop and wait for the heartbeat goroutine to finish before returning,
        // so the connection is fully quiesced before the caller retries.
        close(connDone)
        <-hbDone
        return readErr
}
