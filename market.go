package main

import (
        "context"
        "encoding/json"
        "log"
        "strings"
        "time"

        "github.com/gorilla/websocket"
)

const hsmURL = "wss://mlhsm.kotaksecurities.com"

func marketFeedLoop(ctx context.Context, traderID string) {
        retry := 0
        for {
                select {
                case <-ctx.Done():
                        log.Printf("[%s] Market feed stopped", traderID)
                        return
                default:
                }

                ks := getKotakSession(traderID)
                // FIX: use isLoggedIn() — previously read LoggedIn without holding mu (data race).
                if ks == nil || !ks.isLoggedIn() {
                        return
                }

                err := runMarketFeedConn(ctx, traderID, ks)
                if err == nil || ctx.Err() != nil {
                        return
                }

                retry++
                wait := time.Duration(retry*5) * time.Second
                if wait > 60*time.Second {
                        wait = 60 * time.Second
                }
                if retry > 10 {
                        log.Printf("[%s] Market feed giving up after 10 retries", traderID)
                        return
                }

                log.Printf("[%s] Market feed disconnected (%v), retry %d in %v", traderID, err, retry, wait)

                select {
                case <-ctx.Done():
                        return
                case <-time.After(wait):
                }
        }
}

func runMarketFeedConn(ctx context.Context, traderID string, ks *KotakSession) error {
        dialer := websocket.Dialer{
                HandshakeTimeout: 10 * time.Second,
        }

        conn, _, err := dialer.DialContext(ctx, hsmURL, nil)
        if err != nil {
                return err
        }
        defer conn.Close()

        ks.mu.Lock()
        ks.MarketWS = conn
        ks.SubscribedToks = make(map[string]bool)
        ks.mu.Unlock()

        defer func() {
                ks.mu.Lock()
                ks.MarketWS = nil
                ks.mu.Unlock()
        }()

        // Build connect message — include dataCenter when available (required per Kotak docs).
        ks.mu.RLock()
        token := ks.SessionToken
        sid := ks.SessionSid
        dc := ks.DataCenter
        ks.mu.RUnlock()

        connectMsg := map[string]string{
                "Authorization": token,
                "Sid":           sid,
                "type":          "cn",
        }
        if dc != "" {
                connectMsg["dataCenter"] = dc
        }
        connectData, _ := json.Marshal(connectMsg)

        // FIX: all writes go through ks.wsMu — gorilla/websocket forbids concurrent writers.
        ks.wsMu.Lock()
        writeErr := conn.WriteMessage(websocket.TextMessage, connectData)
        ks.wsMu.Unlock()
        if writeErr != nil {
                return writeErr
        }

        log.Printf("[%s] Market feed connected to HSM (dataCenter=%q)", traderID, dc)

        // Immediately subscribe all open positions so P&L ticks start flowing right away —
        // same behaviour as the Kotak official app which subscribes on connect.
        // Without this, P&L only updates after the first REST /api/positions poll (up to 2s delay).
        go func() {
                time.Sleep(300 * time.Millisecond) // let HSM process the cn message
                ks := getKotakSession(traderID)
                if ks == nil || !ks.isLoggedIn() {
                        return
                }
                posData, err := kotakGetPositions(ks)
                if err != nil {
                        return
                }
                stat := strings.ToLower(getString(posData["stat"]))
                if stat != "ok" {
                        return
                }
                data, _ := posData["data"].([]interface{})
                if len(data) == 0 {
                        return
                }
                subscribeOpenPositions(traderID, ks, data)
                log.Printf("[%s] HSM: auto-subscribed %d open positions on connect", traderID, len(data))
        }()

        // connDone is closed when the read loop exits (normally or on error).
        // The heartbeat goroutine selects on it so it exits immediately instead of
        // waiting up to 30 s for the next ticker tick (FIX for reconnect delay bug).
        connDone := make(chan struct{})
        heartbeatDone := make(chan struct{})

        // BUG FIX: when ctx is cancelled (user logout), conn.ReadMessage() would block
        // for up to 90 s before the read deadline fires.  Close the connection as soon
        // as the context is done so the read loop exits immediately.
        go func() {
                select {
                case <-ctx.Done():
                        conn.Close()
                case <-connDone: // connection already closed normally — nothing to do
                }
        }()

        go func() {
                defer close(heartbeatDone)
                ticker := time.NewTicker(30 * time.Second)
                defer ticker.Stop()
                hbMsg, _ := json.Marshal(map[string]string{"type": "ti", "scrips": ""})
                for {
                        select {
                        case <-ctx.Done():
                                return
                        case <-connDone:
                                // FIX: exit immediately when connection drops instead of waiting for next tick.
                                return
                        case <-ticker.C:
                                ks.wsMu.Lock()
                                werr := conn.WriteMessage(websocket.TextMessage, hbMsg)
                                ks.wsMu.Unlock()
                                if werr != nil {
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
                        <-heartbeatDone
                        return nil
                default:
                }

                conn.SetReadDeadline(time.Now().Add(90 * time.Second))
                _, msg, err := conn.ReadMessage()
                if err != nil {
                        readErr = err
                        break
                }

                ks := getKotakSession(traderID)
                // FIX: isLoggedIn() — previously read without lock.
                if ks == nil || !ks.isLoggedIn() {
                        break
                }

                var tick map[string]interface{}
                if err := json.Unmarshal(msg, &tick); err != nil {
                        continue
                }

                ltpRaw := tick["ltp"]
                if ltpRaw == nil {
                        ltpRaw = tick["LTP"]
                }
                tok := getString(tick["tk"])

                if ltpRaw != nil && tok != "" {
                        tokToSym.RLock()
                        sym := ""
                        if tokToSym.m[traderID] != nil {
                                sym = tokToSym.m[traderID][tok].Sym
                        }
                        tokToSym.RUnlock()

                        if sym != "" {
                                ltp := parseFloat(ltpRaw)
                                // Inline broadcast — no goroutine per tick.
                                // broadcastToUser is fast (buffered channel sends) so
                                // blocking the read loop is negligible vs spawning goroutines.
                                broadcastToUser(traderID, map[string]interface{}{
                                        "type": "ltp_tick",
                                        "src":  "hsm",
                                        "sym":  sym,
                                        "ltp":  ltp,
                                })
                        }
                }

                if subScrips := getString(tick["scrips"]); subScrips != "" && tok == "" {
                        log.Printf("[%s] HSM: %s", traderID, string(msg)[:min(120, len(msg))])
                }
        }

        // Signal heartbeat goroutine and wait for it before returning.
        close(connDone)
        <-heartbeatDone
        return readErr
}

// subscribeMarketScrips sends a market feed subscription message to the HSM WebSocket.
// FIX: now serialised under ks.wsMu — previously could race with the heartbeat writer.
func subscribeMarketScrips(traderID string, scrips string) {
        ks := getKotakSession(traderID)
        if ks == nil {
                return
        }

        ks.mu.RLock()
        ws := ks.MarketWS
        ks.mu.RUnlock()

        if ws == nil {
                return
        }

        conn, ok := ws.(*websocket.Conn)
        if !ok {
                return
        }

        msg, _ := json.Marshal(map[string]interface{}{
                "type":       "mws",
                "scrips":     scrips,
                "channelnum": 1,
        })

        ks.wsMu.Lock()
        conn.WriteMessage(websocket.TextMessage, msg)
        ks.wsMu.Unlock()

        log.Printf("[%s] Subscribed market feed: %s", traderID, scrips[:min(120, len(scrips))])
}
