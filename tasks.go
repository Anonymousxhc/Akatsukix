package main

import (
        "context"
        "log"
        "sync"
        "time"
)

type userTaskSet struct {
        spotCancel      context.CancelFunc
        ltpCancel       context.CancelFunc
        heartbeatCancel context.CancelFunc
        marketCancel    context.CancelFunc
        hsiCancel       context.CancelFunc
}

var userTasks = struct {
        sync.Mutex
        m map[string]*userTaskSet
}{m: make(map[string]*userTaskSet)}

// tokInfo maps an exchange token to its trading symbol and exchange segment.
// Storing the segment here fixes the ltpPoller bug where nse_fo was hardcoded
// for all positions regardless of actual segment.
type tokInfo struct {
        Sym string
        Seg string
}

var tokToSym = struct {
        sync.RWMutex
        m map[string]map[string]tokInfo
}{m: make(map[string]map[string]tokInfo)}

var countedOrders = struct {
        sync.Mutex
        m map[string]map[string]bool
}{m: make(map[string]map[string]bool)}

// cancelUserTaskGoroutines cancels any running background goroutines for the
// trader WITHOUT touching the Kotak session or logging out.  Called from
// startUserTasks so that a reconnect doesn't kill the freshly-created session.
func cancelUserTaskGoroutines(traderID string) {
        userTasks.Lock()
        tasks, ok := userTasks.m[traderID]
        if ok {
                delete(userTasks.m, traderID)
        }
        userTasks.Unlock()

        if tasks != nil {
                tasks.spotCancel()
                tasks.ltpCancel()
                tasks.heartbeatCancel()
                tasks.marketCancel()
                tasks.hsiCancel()
        }
}

func startUserTasks(traderID string) {
        // FIX: only cancel goroutine contexts — do NOT call stopUserTasks which
        // calls ks.logout()+removeKotakSession and wipes the just-connected session,
        // causing immediate 401s on every subsequent API call.
        cancelUserTaskGoroutines(traderID)

        spotCtx, spotCancel := context.WithCancel(context.Background())
        ltpCtx, ltpCancel := context.WithCancel(context.Background())
        hbCtx, hbCancel := context.WithCancel(context.Background())
        _, mktCancel := context.WithCancel(context.Background())
        hsiCtx, hsiCancel := context.WithCancel(context.Background())

        userTasks.Lock()
        userTasks.m[traderID] = &userTaskSet{
                spotCancel:      spotCancel,
                ltpCancel:       ltpCancel,
                heartbeatCancel: hbCancel,
                marketCancel:    mktCancel,
                hsiCancel:       hsiCancel,
        }
        userTasks.Unlock()

        go spotPoller(spotCtx, traderID)
        go ltpPoller(ltpCtx, traderID)
        go orderHeartbeat(hbCtx, traderID)
        go hsiLoop(hsiCtx, traderID)
}

func stopUserTasks(traderID string) {
        userTasks.Lock()
        tasks, ok := userTasks.m[traderID]
        if ok {
                delete(userTasks.m, traderID)
        }
        userTasks.Unlock()

        if tasks != nil {
                tasks.spotCancel()
                tasks.ltpCancel()
                tasks.heartbeatCancel()
                tasks.marketCancel()
                tasks.hsiCancel()
        }

        ks := getKotakSession(traderID)
        if ks != nil {
                ks.logout()
        }
        removeKotakSession(traderID)

        tokToSym.Lock()
        delete(tokToSym.m, traderID)
        tokToSym.Unlock()

        // FIX: clean up countedOrders so the map doesn't grow forever across many traders.
        countedOrders.Lock()
        delete(countedOrders.m, traderID)
        countedOrders.Unlock()
}

func stopAllTasks() {
        userTasks.Lock()
        all := make([]string, 0, len(userTasks.m))
        for id := range userTasks.m {
                all = append(all, id)
        }
        userTasks.Unlock()

        for _, id := range all {
                stopUserTasks(id)
        }
}

func spotPoller(ctx context.Context, traderID string) {
        ticker := time.NewTicker(500 * time.Millisecond)
        defer ticker.Stop()

        for {
                select {
                case <-ctx.Done():
                        return
                case <-ticker.C:
                        ks := getKotakSession(traderID)
                        // FIX: use isLoggedIn() which holds RLock — previously read without lock (data race).
                        // Use continue (not return) so a transient !isLoggedIn() doesn't kill the poller
                        // permanently; ctx.Done() is the authoritative exit signal.
                        if ks == nil || !ks.isLoggedIn() {
                                continue
                        }

                        indices := []string{"NIFTY", "BANKNIFTY", "SENSEX"}
                        var wg sync.WaitGroup
                        for _, idx := range indices {
                                wg.Add(1)
                                go func(idx string) {
                                        defer wg.Done()
                                        price, err := kotakGetSpot(ks, idx)
                                        if err == nil && price > 0 {
                                                setSpotCache(idx, price)
                                                // Push directly to the browser via WebSocket —
                                                // eliminates the second REST poll (frontend → server)
                                                // so spot reaches the UI as soon as we have it.
                                                broadcastToUser(traderID, map[string]interface{}{
                                                        "type":  "spot_tick",
                                                        "index": idx,
                                                        "spot":  price,
                                                })
                                        }
                                }(idx)
                        }
                        wg.Wait()
                }
        }
}

// ltpPoller fetches LTP for all open position tokens every 500ms and pushes
// ltp_tick WebSocket messages — mirroring spotPoller so P&L updates at the
// same cadence as spot price, independent of HSM tick rate.
func ltpPoller(ctx context.Context, traderID string) {
        ticker := time.NewTicker(500 * time.Millisecond)
        defer ticker.Stop()

        for {
                select {
                case <-ctx.Done():
                        return
                case <-ticker.C:
                        ks := getKotakSession(traderID)
                        if ks == nil || !ks.isLoggedIn() {
                                continue
                        }

                        // Snapshot the tok→info map so we don't hold the lock during HTTP calls.
                        tokToSym.RLock()
                        tokMap := make(map[string]tokInfo, len(tokToSym.m[traderID]))
                        for tok, info := range tokToSym.m[traderID] {
                                tokMap[tok] = info
                        }
                        tokToSym.RUnlock()

                        if len(tokMap) == 0 {
                                continue
                        }

                        var wg sync.WaitGroup
                        for tok, info := range tokMap {
                                wg.Add(1)
                                go func(tok string, info tokInfo) {
                                        defer wg.Done()
                                        seg := info.Seg
                                        if seg == "" {
                                                seg = "nse_fo"
                                        }
                                        q, err := kotakFetchQuote(ks, seg, tok, "ltp")
                                        if err != nil {
                                                return
                                        }
                                        ltp := parseFloat(q["ltp"])
                                        if ltp > 0 {
                                                broadcastToUser(traderID, map[string]interface{}{
                                                        "type": "ltp_tick",
                                                        "src":  "rest",
                                                        "sym":  info.Sym,
                                                        "ltp":  ltp,
                                                })
                                        }
                                }(tok, info)
                        }
                        wg.Wait()
                }
        }
}

func orderHeartbeat(ctx context.Context, traderID string) {
        // FIX: initial delay was time.Sleep(10s) which ignored ctx.Done().
        // Use select so shutdown is immediate.
        select {
        case <-ctx.Done():
                return
        case <-time.After(10 * time.Second):
        }

        ticker := time.NewTicker(15 * time.Second)
        defer ticker.Stop()

        for {
                select {
                case <-ctx.Done():
                        return
                case <-ticker.C:
                        ks := getKotakSession(traderID)
                        // FIX: use isLoggedIn() — previously read without lock.
                        // Use continue so a transient session hiccup doesn't stop heartbeats permanently.
                        if ks == nil || !ks.isLoggedIn() {
                                continue
                        }
                        warmOrderConnection(ks)
                }
        }
}

// pushPositionsAfterOrder fetches and broadcasts positions after an order, at each
// specified delay (in seconds). This keeps the frontend P&L display up-to-date.
func pushPositionsAfterOrder(traderID string, ks *KotakSession, delays []float64) {
        for _, delay := range delays {
                time.Sleep(time.Duration(delay * float64(time.Second)))

                ks := getKotakSession(traderID)
                // FIX: use isLoggedIn() — previously read without lock.
                if ks == nil || !ks.isLoggedIn() {
                        return
                }

                posData, err := kotakGetPositions(ks)
                if err != nil {
                        log.Printf("[%s] positions push error: %v", traderID, err)
                        continue
                }

                stat := getString(posData["stat"])
                if stat != "Ok" && stat != "ok" {
                        continue
                }

                data, _ := posData["data"].([]interface{})
                for _, item := range data {
                        p, ok := item.(map[string]interface{})
                        if !ok {
                                continue
                        }
                        ba := parseFloat(firstOf(p, "buyAmt", "cfBuyAmt"))
                        sa := parseFloat(firstOf(p, "sellAmt", "cfSellAmt"))
                        p["_pnl"] = sa - ba
                        lp := parseFloat(firstOf(p, "lp", "ltp", "lastPrice"))
                        if lp > 0 {
                                p["_ltp"] = lp
                        }
                }

                broadcastToUser(traderID, map[string]interface{}{
                        "type": "positions_push",
                        "data": posData,
                })

                go subscribeOpenPositions(traderID, ks, data)
        }
}

// subscribeOpenPositions maps open position tokens → trading symbols and subscribes them
// to the HSM market feed so that live LTP ticks drive P&L updates.
//
// FIX (two bugs resolved):
//  1. Previously the function held ks.mu.Lock() for its entire body and then also
//     tried to acquire tokToSym.Lock() — inconsistent lock ordering risking deadlock.
//     Now each lock is acquired and released independently (no nested locking).
//  2. The actual subscribeMarketScrips call was a "Would subscribe" log stub — now fixed.
func subscribeOpenPositions(traderID string, ks *KotakSession, positions []interface{}) {
        newScrips := ""

        for _, item := range positions {
                p, ok := item.(map[string]interface{})
                if !ok {
                        continue
                }

                bq := int(parseFloat(firstOf(p, "flBuyQty", "cfBuyQty", "buyQty")))
                sq := int(parseFloat(firstOf(p, "flSellQty", "cfSellQty", "sellQty")))
                if bq-sq == 0 {
                        continue
                }

                tok := getString(p["tok"])
                seg := getString(p["exSeg"])
                if seg == "" {
                        seg = "nse_fo"
                }
                sym := getString(p["trdSym"])

                if tok == "" || sym == "" {
                        continue
                }

                // Update tok→{sym,seg} mapping so ltpPoller uses the correct segment.
                tokToSym.Lock()
                if tokToSym.m[traderID] == nil {
                        tokToSym.m[traderID] = make(map[string]tokInfo)
                }
                tokToSym.m[traderID][tok] = tokInfo{Sym: sym, Seg: seg}
                tokToSym.Unlock()

                // Update subscribed set under its own brief lock.
                ks.mu.Lock()
                if !ks.SubscribedToks[tok] {
                        ks.SubscribedToks[tok] = true
                        newScrips += seg + "|" + tok + "&"
                }
                ks.mu.Unlock()
        }

        if newScrips != "" {
                subscribeMarketScrips(traderID, newScrips)
        }
}

func firstOf(m map[string]interface{}, keys ...string) interface{} {
        for _, k := range keys {
                if v, ok := m[k]; ok && v != nil {
                        return v
                }
        }
        return nil
}
