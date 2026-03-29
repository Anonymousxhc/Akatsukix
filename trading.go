package main

import (
        "encoding/json"
        "fmt"
        "log"
        "net/http"
        "strconv"
        "strings"
        "sync"
        "time"

        "github.com/gin-gonic/gin"
)

func handleSpot(c *gin.Context) {
        traderID, ok := requireAuth(c)
        if !ok {
                return
        }
        idx := strings.ToUpper(c.Param("idx"))
        price := getSpotCache(idx)
        if price > 0 {
                c.JSON(http.StatusOK, gin.H{"spot": price, "index": idx, "source": "cache"})
                return
        }
        ks := getKotakSession(traderID)
        if ks == nil || !ks.isLoggedIn() {
                c.JSON(http.StatusUnauthorized, gin.H{"detail": "Kotak not connected"})
                return
        }
        p, err := kotakGetSpot(ks, idx)
        if err != nil {
                c.JSON(http.StatusOK, gin.H{"spot": 0, "error": err.Error()})
                return
        }
        setSpotCache(idx, p)
        c.JSON(http.StatusOK, gin.H{"spot": p, "index": idx})
}

func handleExpiries(c *gin.Context) {
        _, ok := requireAuth(c)
        if !ok {
                return
        }
        idx := c.Param("idx")
        result := getExpiries(idx)
        c.JSON(http.StatusOK, result)
}

func handleOptionChain(c *gin.Context) {
        traderID, ok := requireAuth(c)
        if !ok {
                return
        }
        idx := c.Param("idx")
        expiry := c.Query("expiry")
        numStrikes := 5
        if s := c.Query("num_strikes"); s != "" {
                fmt.Sscanf(s, "%d", &numStrikes)
        }

        spot := getSpotCache(idx)
        if spot <= 0 {
                ks := getKotakSession(traderID)
                if ks != nil && ks.isLoggedIn() {
                        spot, _ = kotakGetSpot(ks, idx)
                        if spot > 0 {
                                setSpotCache(idx, spot)
                        }
                }
        }

        if spot <= 0 {
                c.JSON(http.StatusOK, gin.H{"error": "Spot price unavailable"})
                return
        }

        result := queryChainFast(idx, spot, numStrikes, expiry)
        c.JSON(http.StatusOK, result)
}

// ─── Fast order (fire-and-forget, result pushed via WebSocket) ───────────────

type fastOrderRequest struct {
        JData  string `json:"jData"`
        Action string `json:"action"`
}

func handleFastOrder(c *gin.Context) {
        traderID, ok := requireAuth(c)
        if !ok {
                return
        }
        ks, ok := requireKotak(c)
        if !ok {
                return
        }

        var req fastOrderRequest
        if err := c.ShouldBindJSON(&req); err != nil || req.JData == "" {
                c.JSON(http.StatusBadRequest, gin.H{"stat": "Not_Ok", "emsg": "jData required"})
                return
        }

        // Fire-and-forget: return immediately, result pushed over WebSocket.
        go executeFastOrder(traderID, ks, req.JData, req.Action)

        c.JSON(http.StatusOK, gin.H{"status": "sent", "ts": time.Now().UnixMilli()})
}

// executeFastOrder sends the order, applies LTP-fallback if needed, then
// broadcasts the result and triggers a positions refresh — all async.
func executeFastOrder(traderID string, ks *KotakSession, jData, action string) {
        t0 := time.Now()
        result, err := kotakFastOrder(ks, jData)
        elapsed := time.Since(t0).Milliseconds()
        if err != nil {
                broadcastToUser(traderID, map[string]interface{}{
                        "type":    "order_result",
                        "data":    map[string]interface{}{"stat": "Not_Ok", "emsg": err.Error()},
                        "action":  action,
                        "elapsed": elapsed,
                })
                return
        }

        log.Printf("FAST ORDER %dms [%s]: %v", elapsed, traderID, result)

        // LTP fallback: if Kotak rejects with "LTP" in error, retry as limit order.
        stat := getString(result["stat"])
        if stat == "Not_Ok" || stat == "not_ok" {
                errMsg := getString(result["emsg"]) + getString(result["errMsg"])
                if strings.Contains(errMsg, "LTP") {
                        if retried, ok2 := ltpFallbackFastOrder(ks, jData); ok2 {
                                trackOrderID(traderID, ks, retried)
                                broadcastToUser(traderID, map[string]interface{}{
                                        "type":    "order_result",
                                        "data":    retried,
                                        "action":  action,
                                        "elapsed": elapsed,
                                })
                                go pushPositionsAfterOrder(traderID, ks, []float64{0.4, 1.2})
                                return
                        }
                }
        }

        trackOrderID(traderID, ks, result)
        broadcastToUser(traderID, map[string]interface{}{
                "type":    "order_result",
                "data":    result,
                "action":  action,
                "elapsed": elapsed,
        })
        go pushPositionsAfterOrder(traderID, ks, []float64{0.4, 1.2})
}

// ltpFallbackFastOrder retries the jData order as a limit order priced at LTP±0.2%.
func ltpFallbackFastOrder(ks *KotakSession, jData string) (map[string]interface{}, bool) {
        var parsed map[string]interface{}
        if err := json.Unmarshal([]byte(jData), &parsed); err != nil {
                return nil, false
        }

        tok := getString(parsed["tok"])
        es := getString(parsed["es"])
        ts := getString(parsed["ts"])
        tt := getString(parsed["tt"])
        if es == "" || tt == "" {
                return nil, false
        }

        // Prefer token lookup, fall back to symbol.
        lookupKey := tok
        if lookupKey == "" {
                lookupKey = ts
        }
        q, err := kotakFetchQuote(ks, es, lookupKey, "ltp")
        if err != nil {
                return nil, false
        }
        ltp := parseFloat(q["ltp"])
        if ltp <= 0 {
                return nil, false
        }

        mult := 1.002
        if tt == "S" {
                mult = 0.998
        }
        pr := fmt.Sprintf("%.2f", ltp*mult)

        parsed["pt"] = "L"
        parsed["pr"] = pr
        newJData, err := json.Marshal(parsed)
        if err != nil {
                return nil, false
        }

        result, err := kotakFastOrder(ks, string(newJData))
        if err != nil {
                return nil, false
        }
        return result, true
}

// trackOrderID adds a successful order's nOrdNo to the session's OurOrderIDs set.
func trackOrderID(traderID string, ks *KotakSession, result map[string]interface{}) {
        ordNo := getString(result["nOrdNo"])
        if ordNo == "" {
                ordNo = getString(result["orderNo"])
        }
        if ordNo == "" {
                return
        }
        ks.mu.Lock()
        if ks.OurOrderIDs == nil {
                ks.OurOrderIDs = make(map[string]bool)
        }
        ks.OurOrderIDs[ordNo] = true
        ks.mu.Unlock()
}

// ─── Quick order ─────────────────────────────────────────────────────────────

type quickOrderRequest struct {
        Es  string `json:"es"`
        Ts  string `json:"ts"`
        Tt  string `json:"tt"`
        Qty int    `json:"qty"`
        Tok string `json:"tok"`
        Lot int    `json:"lot"`
        Pc  string `json:"pc"`
        Pt  string `json:"pt"`
        Pr  string `json:"pr"`
        Tp  string `json:"tp"`
}

func handleQuickOrder(c *gin.Context) {
        traderID, ok := requireAuth(c)
        if !ok {
                return
        }
        ks, ok := requireKotak(c)
        if !ok {
                return
        }

        var req quickOrderRequest
        if err := c.ShouldBindJSON(&req); err != nil {
                c.JSON(http.StatusBadRequest, gin.H{"stat": "Not_Ok", "emsg": "Invalid request"})
                return
        }

        qty := req.Qty
        if qty <= 0 {
                qty = req.Lot
        }
        if qty <= 0 {
                qty = 1
        }

        if req.Es == "" || req.Ts == "" || req.Tt == "" {
                c.JSON(http.StatusBadRequest, gin.H{"stat": "Not_Ok", "emsg": "es, ts, tt required"})
                return
        }

        result, err := kotakPlaceOrder(ks, req.Es, req.Ts, req.Tt, qty, req.Pc, req.Pt, req.Pr, req.Tp)
        if err != nil {
                log.Printf("[%s] Quick order error: %v", traderID, err)
                c.JSON(http.StatusOK, result)
                return
        }

        // LTP fallback for quick order.
        stat := getString(result["stat"])
        if stat == "Not_Ok" || stat == "not_ok" {
                errMsg := getString(result["emsg"]) + getString(result["errMsg"])
                if strings.Contains(errMsg, "LTP") {
                        tok := req.Tok
                        lookupKey := tok
                        if lookupKey == "" {
                                lookupKey = req.Ts
                        }
                        q, qErr := kotakFetchQuote(ks, req.Es, lookupKey, "ltp")
                        if qErr == nil {
                                ltp := parseFloat(q["ltp"])
                                if ltp > 0 {
                                        mult := 1.002
                                        if req.Tt == "S" {
                                                mult = 0.998
                                        }
                                        pr := fmt.Sprintf("%.2f", ltp*mult)
                                        // FIX: use the order's own product code, not hardcoded MIS,
                                        // so NRML retry orders close/open on the correct product.
                                        retryPc := req.Pc
                                        if retryPc == "" {
                                                retryPc = "MIS"
                                        }
                                        r2, _ := kotakPlaceOrder(ks, req.Es, req.Ts, req.Tt, qty, retryPc, "L", pr, "0")
                                        if r2 != nil {
                                                result = r2
                                        }
                                }
                        }
                }
        }

        trackOrderID(traderID, ks, result)

        side := "BUY"
        if req.Tt == "S" {
                side = "SELL"
        }
        broadcastToUser(traderID, map[string]interface{}{
                "type":   "order_update",
                "data":   result,
                "action": fmt.Sprintf("%s %s x%d", side, req.Ts, qty),
        })

        go pushPositionsAfterOrder(traderID, ks, []float64{0.4, 1.2})
        c.JSON(http.StatusOK, result)
}

// ─── Cancel order ─────────────────────────────────────────────────────────────

type cancelOrderRequest struct {
        On      string `json:"on"`
        OrderNo string `json:"orderNo"`
}

func handleCancelOrder(c *gin.Context) {
        traderID, ok := requireAuth(c)
        if !ok {
                return
        }
        ks, ok := requireKotak(c)
        if !ok {
                return
        }

        var req cancelOrderRequest
        if err := c.ShouldBindJSON(&req); err != nil {
                c.JSON(http.StatusBadRequest, gin.H{"stat": "Not_Ok", "emsg": "on/orderNo required"})
                return
        }
        orderNo := req.On
        if orderNo == "" {
                orderNo = req.OrderNo
        }
        if orderNo == "" {
                c.JSON(http.StatusBadRequest, gin.H{"stat": "Not_Ok", "emsg": "on/orderNo required"})
                return
        }

        result, err := kotakCancelOrder(ks, orderNo)
        if err != nil {
                log.Printf("[%s] Cancel order error: %v", traderID, err)
        }

        // Broadcast cancellation over WebSocket (matches Python behaviour).
        broadcastToUser(traderID, map[string]interface{}{
                "type": "order_cancelled",
                "data": result,
        })

        c.JSON(http.StatusOK, result)
}

// ─── Close-all ───────────────────────────────────────────────────────────────

func handleCloseAll(c *gin.Context) {
        traderID, ok := requireAuth(c)
        if !ok {
                return
        }
        ks, ok := requireKotak(c)
        if !ok {
                return
        }

        // Fetch positions ourselves — Python does this; Go previously required frontend to send them.
        posData, err := kotakGetPositions(ks)
        if err != nil {
                c.JSON(http.StatusOK, gin.H{"status": "error", "message": err.Error()})
                return
        }
        stat := strings.ToLower(getString(posData["stat"]))
        if stat != "ok" {
                c.JSON(http.StatusOK, gin.H{"status": "error", "message": "No positions to close"})
                return
        }
        data, _ := posData["data"].([]interface{})
        if len(data) == 0 {
                c.JSON(http.StatusOK, gin.H{"status": "error", "message": "No positions to close"})
                return
        }

        type orderSpec struct {
                ts, es, tt, pc string
                qty             int
        }
        var orders []orderSpec
        for _, item := range data {
                pos, ok2 := item.(map[string]interface{})
                if !ok2 {
                        continue
                }
                bq := int(parseFloat(firstOf(pos, "flBuyQty", "cfBuyQty", "buyQty")))
                sq := int(parseFloat(firstOf(pos, "flSellQty", "cfSellQty", "sellQty")))
                netQty := bq - sq
                // Python: int(pos["netQty"]) if "netQty" in pos else (bq - sq)
                if nqStr := getString(pos["netQty"]); nqStr != "" {
                        if nq, err2 := strconv.Atoi(nqStr); err2 == nil {
                                netQty = nq
                        }
                }
                if netQty == 0 {
                        continue
                }
                ts := getString(firstOf(pos, "trdSym", "ts"))
                // Python prefers "seg" first, then "exSeg" — matches Kotak positions API field names.
                es := getString(firstOf(pos, "seg", "exSeg", "es"))
                if es == "" {
                        es = "nse_fo"
                }
                if ts == "" {
                        continue
                }
                // FIX: read the actual product code from the position so NRML/CNC
                // positions are closed correctly. Hardcoding "MIS" was causing close
                // orders for NRML positions to fail or open a new MIS short.
                pc := getString(firstOf(pos, "prod", "pc"))
                if pc == "" {
                        pc = "MIS"
                }
                tt := "S"
                qty := netQty
                if netQty < 0 {
                        tt = "B"
                        qty = -netQty
                }
                orders = append(orders, orderSpec{ts: ts, es: es, tt: tt, pc: pc, qty: qty})
        }

        type closeResult struct {
                Symbol string      `json:"symbol"`
                Qty    int         `json:"qty"`
                Side   string      `json:"side"`
                Result interface{} `json:"result"`
        }
        // Python places all close-all orders concurrently via asyncio.gather — match that with goroutines.
        resultsCh := make(chan closeResult, len(orders))
        var wg sync.WaitGroup
        for _, o := range orders {
                wg.Add(1)
                go func(o orderSpec) {
                        defer wg.Done()
                        r, _ := kotakPlaceOrder(ks, o.es, o.ts, o.tt, o.qty, o.pc, "MKT", "0", "0")
                        if r != nil {
                                trackOrderID(traderID, ks, r)
                        }
                        resultsCh <- closeResult{o.ts, o.qty, o.tt, r}
                }(o)
        }
        wg.Wait()
        close(resultsCh)
        var results []closeResult
        for r := range resultsCh {
                results = append(results, r)
        }

        // Broadcast close_all event (matches Python behaviour).
        broadcastToUser(traderID, map[string]interface{}{
                "type":  "close_all",
                "count": len(results),
        })

        c.JSON(http.StatusOK, gin.H{
                "status":  "ok",
                "closed":  len(results),
                "results": results,
        })
}

// ─── Orderbook (brokerage counted on complete/traded, not at placement) ───────

func handleOrderbook(c *gin.Context) {
        traderID, ok := requireAuth(c)
        if !ok {
                return
        }
        ks, ok := requireKotak(c)
        if !ok {
                return
        }

        result, err := kotakGetOrderbook(ks)
        if err != nil {
                c.JSON(http.StatusOK, gin.H{"stat": "Not_Ok", "emsg": err.Error()})
                return
        }

        // Count brokerage saved when our orders reach complete/traded status.
        // Mirrors Python api_orderbook logic exactly.
        stat := strings.ToLower(getString(result["stat"]))
        if stat == "ok" {
                data, _ := result["data"].([]interface{})
                ks.mu.RLock()
                ourIDs := ks.OurOrderIDs
                ks.mu.RUnlock()
                if len(ourIDs) > 0 && len(data) > 0 {
                        countedOrders.Lock()
                        if countedOrders.m[traderID] == nil {
                                countedOrders.m[traderID] = make(map[string]bool)
                        }
                        counted := countedOrders.m[traderID]
                        newCount := 0
                        for _, item := range data {
                                o, ok2 := item.(map[string]interface{})
                                if !ok2 {
                                        continue
                                }
                                ordNo := getString(o["nOrdNo"])
                                if ordNo == "" {
                                        continue
                                }
                                ks.mu.RLock()
                                inOurs := ks.OurOrderIDs[ordNo]
                                ks.mu.RUnlock()
                                if !inOurs || counted[ordNo] {
                                        continue
                                }
                                ordSt := strings.ToLower(getString(o["ordSt"]))
                                if strings.Contains(ordSt, "complete") || strings.Contains(ordSt, "traded") {
                                        counted[ordNo] = true
                                        newCount++
                                }
                        }
                        countedOrders.Unlock()
                        if newCount > 0 {
                                go func(n int) {
                                        amt := n * 10
                                        newBrokerage, err2 := incrementBrokerageSaved(traderID, amt)
                                        if err2 == nil {
                                                broadcastToUser(traderID, map[string]interface{}{
                                                        "type":           "brokerage_update",
                                                        "brokerageSaved": newBrokerage,
                                                })
                                        }
                                }(newCount)
                        }
                }
        }

        c.JSON(http.StatusOK, result)
}

// ─── Positions ────────────────────────────────────────────────────────────────

func handlePositions(c *gin.Context) {
        traderID, ok := requireAuth(c)
        if !ok {
                return
        }
        ks, ok := requireKotak(c)
        if !ok {
                return
        }

        result, err := kotakGetPositions(ks)
        if err != nil {
                c.JSON(http.StatusOK, gin.H{"stat": "Not_Ok", "emsg": err.Error()})
                return
        }

        data, _ := result["data"].([]interface{})
        for _, item := range data {
                p, ok2 := item.(map[string]interface{})
                if !ok2 {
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

        go subscribeOpenPositions(traderID, ks, data)
        c.JSON(http.StatusOK, result)
}

// ─── LTP ─────────────────────────────────────────────────────────────────────
// Matches Python api_ltp exactly:
//   request:  {tokens: [{tok, seg, sym}]}
//   response: {stat:"ok", data:{sym: ltp}}  (keyed by trdSym, not token)

type ltpTokenItem struct {
        Tok string `json:"tok"`
        Seg string `json:"seg"`
        Sym string `json:"sym"`
}

type ltpRequest struct {
        Tokens []ltpTokenItem `json:"tokens"`
}

func handleLtp(c *gin.Context) {
        traderID, ok := requireAuth(c)
        if !ok {
                return
        }
        ks, ok := requireKotak(c)
        if !ok {
                return
        }

        var req ltpRequest
        if err := c.ShouldBindJSON(&req); err != nil || len(req.Tokens) == 0 {
                c.JSON(http.StatusOK, gin.H{"stat": "ok", "data": gin.H{}})
                return
        }

        type result struct {
                sym string
                ltp float64
        }
        results := make(chan result, len(req.Tokens))

        for _, t := range req.Tokens {
                go func(t ltpTokenItem) {
                        seg := t.Seg
                        if seg == "" {
                                seg = "nse_fo"
                        }
                        sym := t.Sym
                        ltp := 0.0

                        // Try token first (more precise), fall back to symbol.
                        if t.Tok != "" {
                                q, err := kotakFetchQuote(ks, seg, t.Tok, "ltp")
                                if err == nil {
                                        ltp = parseFloat(q["ltp"])
                                }
                        }
                        if ltp <= 0 && sym != "" {
                                q, err := kotakFetchQuote(ks, seg, sym, "ltp")
                                if err == nil {
                                        ltp = parseFloat(q["ltp"])
                                }
                        }

                        if ltp > 0 && sym != "" {
                                // Keep tokToSym mapping up-to-date so ltpPoller uses the correct segment.
                                if t.Tok != "" {
                                        tokToSym.Lock()
                                        if tokToSym.m[traderID] == nil {
                                                tokToSym.m[traderID] = make(map[string]tokInfo)
                                        }
                                        tokToSym.m[traderID][t.Tok] = tokInfo{Sym: sym, Seg: seg}
                                        tokToSym.Unlock()
                                }
                                results <- result{sym, ltp}
                        } else {
                                results <- result{}
                        }
                }(t)
        }

        data := make(map[string]float64)
        for range req.Tokens {
                r := <-results
                if r.sym != "" && r.ltp > 0 {
                        data[r.sym] = r.ltp
                }
        }

        c.JSON(http.StatusOK, gin.H{"stat": "ok", "data": data})
}

// ─── Limits ───────────────────────────────────────────────────────────────────

func handleLimits(c *gin.Context) {
        _, ok := requireAuth(c)
        if !ok {
                return
        }
        ks, ok := requireKotak(c)
        if !ok {
                return
        }

        result, err := kotakGetLimits(ks)
        if err != nil {
                c.JSON(http.StatusOK, gin.H{"stat": "Not_Ok", "emsg": err.Error()})
                return
        }
        c.JSON(http.StatusOK, result)
}

// ─── HSM credentials for direct browser connection ───────────────────────────

func handleHsmCreds(c *gin.Context) {
        _, ok := requireAuth(c)
        if !ok {
                return
        }
        ks, ok := requireKotak(c)
        if !ok {
                return
        }
        ks.mu.RLock()
        token := ks.SessionToken
        sid := ks.SessionSid
        dc := ks.DataCenter
        ks.mu.RUnlock()
        if token == "" || sid == "" {
                c.JSON(http.StatusServiceUnavailable, gin.H{"error": "Kotak session not active"})
                return
        }
        c.JSON(http.StatusOK, gin.H{
                "token":      token,
                "sid":        sid,
                "dataCenter": dc,
        })
}

// ─── Reload instruments CSV ───────────────────────────────────────────────────

func handleReload(c *gin.Context) {
        traderID, ok := requireAuth(c)
        if !ok {
                return
        }
        ks, ok := requireKotak(c)
        if !ok {
                return
        }

        idx := strings.ToUpper(c.Param("idx"))
        if err := downloadCSV(ks, idx); err != nil {
                log.Printf("[%s] Reload CSV error for %s: %v", traderID, idx, err)
                c.JSON(http.StatusOK, gin.H{"status": "error", "message": err.Error()})
                return
        }

        buildOptionsDB(idx)

        broadcastToUser(traderID, map[string]interface{}{
                "type":  "instruments_ready",
                "index": idx,
        })

        c.JSON(http.StatusOK, gin.H{"status": "ok", "index": idx})
}
