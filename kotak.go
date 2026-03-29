package main

import (
        "bytes"
        "context"
        "encoding/json"
        "fmt"
        "io"
        "log"
        "net/http"
        "sync"
        "time"
)

type KotakSession struct {
        mu             sync.RWMutex
        wsMu           sync.Mutex // serialises all WebSocket writes — gorilla requires single concurrent writer
        UserID         string
        AccessToken    string
        MobileNumber   string
        Mpin           string
        Ucc            string
        SessionToken   string
        SessionSid     string
        BaseURL        string
        OrderURL       string
        ViewToken      string
        ViewSid        string
        DataCenter     string
        LoggedIn       bool
        GreetingName   string
        LoginTime      string
        OurOrderIDs    map[string]bool
        MarketWS       interface{}
        SubscribedToks map[string]bool
        postHeaders    map[string]string
}

func newKotakSession(userID string, creds *KotakCreds) *KotakSession {
        return &KotakSession{
                UserID:         userID,
                AccessToken:    creds.AccessToken,
                MobileNumber:   creds.MobileNumber,
                Mpin:           creds.Mpin,
                Ucc:            creds.Ucc,
                OurOrderIDs:    make(map[string]bool),
                SubscribedToks: make(map[string]bool),
        }
}

// isLoggedIn reads LoggedIn under the read-lock — safe to call from any goroutine.
func (ks *KotakSession) isLoggedIn() bool {
        ks.mu.RLock()
        defer ks.mu.RUnlock()
        return ks.LoggedIn
}

func (ks *KotakSession) quoteHeaders() map[string]string {
        return map[string]string{
                "Authorization": ks.AccessToken,
                "Content-Type":  "application/json",
        }
}

// getPostHeaders returns a fresh copy so callers cannot accidentally mutate shared state.
func (ks *KotakSession) getPostHeaders() map[string]string {
        ks.mu.RLock()
        defer ks.mu.RUnlock()
        src := ks.postHeaders
        if src == nil {
                return map[string]string{
                        "accept":       "application/json",
                        "Auth":         ks.SessionToken,
                        "Sid":          ks.SessionSid,
                        "neo-fin-key":  "neotradeapi",
                        "Content-Type": "application/x-www-form-urlencoded",
                }
        }
        // Return a copy to prevent callers from mutating the shared map.
        out := make(map[string]string, len(src))
        for k, v := range src {
                out[k] = v
        }
        return out
}

// getGetHeaders returns POST headers minus Content-Type, for use with GET requests.
// Matches Python: h = {k: v for k, v in ks.post_headers().items() if k != "Content-Type"}
func (ks *KotakSession) getGetHeaders() map[string]string {
        h := ks.getPostHeaders()
        delete(h, "Content-Type")
        return h
}

func (ks *KotakSession) logout() {
        ks.mu.Lock()
        defer ks.mu.Unlock()
        ks.SessionToken = ""
        ks.SessionSid = ""
        ks.BaseURL = ""
        ks.OrderURL = ""
        ks.ViewToken = ""
        ks.ViewSid = ""
        ks.DataCenter = ""
        ks.LoggedIn = false
        ks.GreetingName = ""
        ks.LoginTime = ""
        ks.postHeaders = nil
}

var kotakSessions = struct {
        sync.RWMutex
        m map[string]*KotakSession
}{m: make(map[string]*KotakSession)}

func getKotakSession(traderID string) *KotakSession {
        kotakSessions.RLock()
        defer kotakSessions.RUnlock()
        return kotakSessions.m[traderID]
}

func setKotakSession(traderID string, ks *KotakSession) {
        kotakSessions.Lock()
        kotakSessions.m[traderID] = ks
        kotakSessions.Unlock()
}

func removeKotakSession(traderID string) {
        kotakSessions.Lock()
        delete(kotakSessions.m, traderID)
        kotakSessions.Unlock()
}

var httpClient = &http.Client{
        Timeout: 15 * time.Second,
        Transport: &http.Transport{
                MaxIdleConns:        50,
                MaxIdleConnsPerHost: 20,
                IdleConnTimeout:     90 * time.Second,
        },
}

var orderClient = &http.Client{
        Timeout: 8 * time.Second,
        Transport: &http.Transport{
                MaxIdleConns:        20,
                MaxIdleConnsPerHost: 10,
                IdleConnTimeout:     60 * time.Second,
        },
}

func doRequest(client *http.Client, method, url string, headers map[string]string, body []byte) ([]byte, error) {
        var bodyReader io.Reader
        if body != nil {
                bodyReader = bytes.NewReader(body)
        }

        req, err := http.NewRequestWithContext(context.Background(), method, url, bodyReader)
        if err != nil {
                return nil, err
        }

        for k, v := range headers {
                req.Header.Set(k, v)
        }

        resp, err := client.Do(req)
        if err != nil {
                return nil, err
        }
        defer resp.Body.Close()

        return io.ReadAll(resp.Body)
}

func kotakLoginTOTP(ks *KotakSession, totp string) (map[string]interface{}, error) {
        payload := map[string]string{
                "mobileNumber": ks.MobileNumber,
                "ucc":          ks.Ucc,
                "totp":         totp,
        }
        body, _ := json.Marshal(payload)

        headers := map[string]string{
                "Authorization": ks.AccessToken,
                "neo-fin-key":   "neotradeapi",
                "Content-Type":  "application/json",
        }

        respBody, err := doRequest(httpClient, "POST", "https://mis.kotaksecurities.com/login/1.0/tradeApiLogin", headers, body)
        if err != nil {
                return nil, err
        }

        var data map[string]interface{}
        if err := json.Unmarshal(respBody, &data); err != nil {
                return nil, err
        }

        d, _ := data["data"].(map[string]interface{})
        if status, _ := d["status"].(string); status == "success" {
                // FIX: protect ViewToken/ViewSid writes with the mutex (previously unprotected).
                ks.mu.Lock()
                ks.ViewToken, _ = d["token"].(string)
                ks.ViewSid, _ = d["sid"].(string)
                ks.mu.Unlock()
                return map[string]interface{}{"status": "success"}, nil
        }

        msg, _ := data["message"].(string)
        if msg == "" {
                msg = fmt.Sprintf("%v", data)
        }
        return map[string]interface{}{"status": "error", "message": msg}, nil
}

func kotakValidateMpin(ks *KotakSession) (map[string]interface{}, error) {
        ks.mu.RLock()
        viewSid := ks.ViewSid
        viewToken := ks.ViewToken
        ks.mu.RUnlock()

        payload := map[string]string{"mpin": ks.Mpin}
        body, _ := json.Marshal(payload)

        headers := map[string]string{
                "Authorization": ks.AccessToken,
                "neo-fin-key":   "neotradeapi",
                "Content-Type":  "application/json",
                "sid":           viewSid,
                "Auth":          viewToken,
        }

        respBody, err := doRequest(httpClient, "POST", "https://mis.kotaksecurities.com/login/1.0/tradeApiValidate", headers, body)
        if err != nil {
                return nil, err
        }

        var data map[string]interface{}
        if err := json.Unmarshal(respBody, &data); err != nil {
                return nil, err
        }

        d, _ := data["data"].(map[string]interface{})
        if status, _ := d["status"].(string); status == "success" {
                ks.mu.Lock()
                ks.SessionToken, _ = d["token"].(string)
                ks.SessionSid, _ = d["sid"].(string)
                ks.BaseURL, _ = d["baseUrl"].(string)
                ks.DataCenter, _ = d["dataCenter"].(string) // FIX: capture dataCenter for HSM connect
                ks.OrderURL = ks.BaseURL + "/quick/order/rule/ms/place"
                ks.LoggedIn = true
                ks.GreetingName, _ = d["greetingName"].(string)
                ks.LoginTime = time.Now().Format(time.RFC3339)
                ks.postHeaders = map[string]string{
                        "accept":       "application/json",
                        "Auth":         ks.SessionToken,
                        "Sid":          ks.SessionSid,
                        "neo-fin-key":  "neotradeapi",
                        "Content-Type": "application/x-www-form-urlencoded",
                }
                // BUG FIX: read GreetingName before Unlock — reading a struct field
                // after releasing its mutex is a data race.
                greeting := ks.GreetingName
                ks.mu.Unlock()
                return map[string]interface{}{"status": "success", "greeting": greeting}, nil
        }

        msg, _ := data["message"].(string)
        if msg == "" {
                msg = fmt.Sprintf("%v", data)
        }
        return map[string]interface{}{"status": "error", "message": msg}, nil
}

func kotakFetchQuote(ks *KotakSession, seg, sym, filt string) (map[string]interface{}, error) {
        url := fmt.Sprintf("%s/script-details/1.0/quotes/neosymbol/%s|%s/%s", ks.BaseURL, seg, sym, filt)
        respBody, err := doRequest(httpClient, "GET", url, ks.quoteHeaders(), nil)
        if err != nil {
                return nil, err
        }

        var data interface{}
        if err := json.Unmarshal(respBody, &data); err != nil {
                return nil, err
        }

        switch v := data.(type) {
        case []interface{}:
                if len(v) > 0 {
                        if m, ok := v[0].(map[string]interface{}); ok {
                                return m, nil
                        }
                }
                return map[string]interface{}{}, nil
        case map[string]interface{}:
                return v, nil
        }
        return map[string]interface{}{}, nil
}

func kotakGetSpot(ks *KotakSession, idx string) (float64, error) {
        type segSym struct{ seg, sym string }
        spotMap := map[string]segSym{
                "NIFTY":      {"nse_cm", "Nifty 50"},
                "BANKNIFTY":  {"nse_cm", "Nifty Bank"},
                "SENSEX":     {"bse_cm", "SENSEX"},
                "FINNIFTY":   {"nse_cm", "Nifty Fin Service"},
                "MIDCPNIFTY": {"nse_cm", "Nifty MidCap Select"},
                "BANKEX":     {"bse_cm", "BANKEX"},
        }
        ss, ok := spotMap[idx]
        if !ok {
                ss = segSym{"nse_cm", "Nifty 50"}
        }

        q, err := kotakFetchQuote(ks, ss.seg, ss.sym, "ltp")
        if err != nil {
                return 0, err
        }

        ltp := parseFloat(q["ltp"])
        return ltp, nil
}

func kotakPlaceOrder(ks *KotakSession, es, ts, tt string, qty int, pc, pt, pr, tp string) (map[string]interface{}, error) {
        if !ks.isLoggedIn() {
                return map[string]interface{}{"stat": "Not_Ok", "emsg": "Not logged in"}, nil
        }

        if pc == "" {
                pc = "MIS"
        }
        if pt == "" {
                pt = "MKT"
        }
        if pr == "" {
                pr = "0"
        }
        if tp == "" {
                tp = "0"
        }

        jData := fmt.Sprintf(`{"am":"NO","dq":"0","es":"%s","mp":"0","pc":"%s","pf":"N","pr":"%s","pt":"%s","qt":"%d","rt":"DAY","tp":"%s","ts":"%s","tt":"%s"}`,
                es, pc, pr, pt, qty, tp, ts, tt)

        log.Printf("ORDER [%s]: %s", ks.UserID, jData)

        body := []byte("jData=" + jData)
        respBody, err := doRequest(orderClient, "POST", ks.BaseURL+"/quick/order/rule/ms/place", ks.getPostHeaders(), body)
        if err != nil {
                return map[string]interface{}{"stat": "Not_Ok", "emsg": err.Error()}, err
        }

        var result map[string]interface{}
        if err := json.Unmarshal(respBody, &result); err != nil {
                return map[string]interface{}{"stat": "Not_Ok", "emsg": "invalid response"}, nil
        }
        log.Printf("RESULT [%s]: %v", ks.UserID, result)
        return result, nil
}

func kotakFastOrder(ks *KotakSession, jData string) (map[string]interface{}, error) {
        body := []byte("jData=" + jData)

        // Read OrderURL under the lock to avoid data race.
        ks.mu.RLock()
        orderURL := ks.OrderURL
        ks.mu.RUnlock()

        log.Printf("FAST ORDER [%s] URL=%s jData=%s", ks.UserID, orderURL, jData)

        respBody, err := doRequest(orderClient, "POST", orderURL, ks.getPostHeaders(), body)
        if err != nil {
                log.Printf("FAST ORDER [%s] HTTP error: %v", ks.UserID, err)
                return map[string]interface{}{"stat": "Not_Ok", "emsg": err.Error()}, err
        }

        log.Printf("FAST ORDER [%s] response: %s", ks.UserID, string(respBody)[:min(300, len(respBody))])

        var result map[string]interface{}
        if err := json.Unmarshal(respBody, &result); err != nil {
                return map[string]interface{}{"stat": "Not_Ok", "emsg": fmt.Sprintf("server error: %s", string(respBody)[:min(200, len(respBody))])}, nil
        }
        return result, nil
}

func kotakCancelOrder(ks *KotakSession, orderNo string) (map[string]interface{}, error) {
        jData := fmt.Sprintf(`{"on":"%s","am":"NO"}`, orderNo)
        body := []byte("jData=" + jData)
        respBody, err := doRequest(httpClient, "POST", ks.BaseURL+"/quick/order/cancel", ks.getPostHeaders(), body)
        if err != nil {
                return map[string]interface{}{"stat": "Not_Ok", "emsg": err.Error()}, err
        }

        var result map[string]interface{}
        json.Unmarshal(respBody, &result)
        return result, nil
}

func kotakGetOrderbook(ks *KotakSession) (map[string]interface{}, error) {
        respBody, err := doRequest(httpClient, "GET", ks.BaseURL+"/quick/user/orders", ks.getGetHeaders(), nil)
        if err != nil {
                return map[string]interface{}{"stat": "Not_Ok", "emsg": err.Error()}, err
        }

        var result map[string]interface{}
        json.Unmarshal(respBody, &result)
        return result, nil
}

func kotakGetPositions(ks *KotakSession) (map[string]interface{}, error) {
        respBody, err := doRequest(httpClient, "GET", ks.BaseURL+"/quick/user/positions", ks.getGetHeaders(), nil)
        if err != nil {
                return map[string]interface{}{"stat": "Not_Ok", "emsg": err.Error()}, err
        }

        var result map[string]interface{}
        json.Unmarshal(respBody, &result)
        return result, nil
}

func kotakGetLimits(ks *KotakSession) (map[string]interface{}, error) {
        jData := `{"seg":"ALL","exch":"ALL","prod":"ALL"}`
        body := []byte("jData=" + jData)
        respBody, err := doRequest(httpClient, "POST", ks.BaseURL+"/quick/user/limits", ks.getPostHeaders(), body)
        if err != nil {
                return map[string]interface{}{"stat": "Not_Ok", "emsg": err.Error()}, err
        }

        var result map[string]interface{}
        json.Unmarshal(respBody, &result)
        return result, nil
}

func kotakFetchScripPaths(ks *KotakSession) ([]string, error) {
        respBody, err := doRequest(httpClient, "GET", ks.BaseURL+"/script-details/1.0/masterscrip/file-paths", ks.quoteHeaders(), nil)
        if err != nil {
                return nil, err
        }

        var data map[string]interface{}
        if err := json.Unmarshal(respBody, &data); err != nil {
                return nil, err
        }

        d, _ := data["data"].(map[string]interface{})
        paths, _ := d["filesPaths"].([]interface{})

        var result []string
        for _, p := range paths {
                if s, ok := p.(string); ok {
                        result = append(result, s)
                }
        }
        return result, nil
}

func warmOrderConnection(ks *KotakSession) {
        ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
        defer cancel()

        baseURL := ""
        ks.mu.RLock()
        baseURL = ks.BaseURL
        ks.mu.RUnlock()

        req, err := http.NewRequestWithContext(ctx, "GET", baseURL+"/quick/user/limits", nil)
        if err != nil {
                return
        }
        for k, v := range ks.getGetHeaders() {
                req.Header.Set(k, v)
        }
        resp, err := orderClient.Do(req)
        if err == nil {
                resp.Body.Close()
                log.Printf("Order connection warmed up for %s", ks.UserID)
        }
}

func parseFloat(v interface{}) float64 {
        if v == nil {
                return 0
        }
        switch n := v.(type) {
        case float64:
                return n
        case float32:
                return float64(n)
        case int:
                return float64(n)
        case int64:
                return float64(n)
        case string:
                var f float64
                fmt.Sscanf(n, "%f", &f)
                return f
        }
        return 0
}

func getString(v interface{}) string {
        if v == nil {
                return ""
        }
        if s, ok := v.(string); ok {
                return s
        }
        return fmt.Sprintf("%v", v)
}

func min(a, b int) int {
        if a < b {
                return a
        }
        return b
}
