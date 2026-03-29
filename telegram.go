package main

import (
        "bytes"
        "encoding/json"
        "fmt"
        "io"
        "log"
        "net/http"
        "strings"
        "sync"
        "time"
)

var tgOffset int64

// tgClient is used exclusively for Telegram long-poll requests (10s server timeout → 15s client timeout).
// Declared at package level to reuse the connection pool across poll iterations.
var tgClient = &http.Client{Timeout: 15 * time.Second}
var pendingApprovals = struct {
        sync.Mutex
        m map[string]map[string]int64
}{m: make(map[string]map[string]int64)}

func tgPost(method string, payload map[string]interface{}) map[string]interface{} {
        if !cfg.TelegramEnabled {
                return nil
        }
        body, _ := json.Marshal(payload)
        url := fmt.Sprintf("https://api.telegram.org/bot%s/%s", cfg.TelegramBotToken, method)

        resp, err := httpClient.Post(url, "application/json", bytes.NewReader(body))
        if err != nil {
                log.Printf("Telegram %s failed: %v", method, err)
                return nil
        }
        defer resp.Body.Close()

        data, _ := io.ReadAll(resp.Body)
        var result map[string]interface{}
        json.Unmarshal(data, &result)
        return result
}

func sendApprovalRequest(traderID, email string) {
        if !cfg.TelegramEnabled {
                return
        }

        text := fmt.Sprintf(
                "🔔 <b>New Registration Request</b>\n\n📧 Email: <code>%s</code>\n🆔 ID: <code>%s</code>",
                email, traderID,
        )
        markup := map[string]interface{}{
                "inline_keyboard": [][]map[string]interface{}{{
                        {"text": "✅ Approve", "callback_data": "approve:" + traderID},
                        {"text": "❌ Reject", "callback_data": "reject:" + traderID},
                }},
        }

        pendingApprovals.Lock()
        pendingApprovals.m[traderID] = make(map[string]int64)
        pendingApprovals.Unlock()

        for _, adminID := range cfg.TelegramAdminIDs {
                r := tgPost("sendMessage", map[string]interface{}{
                        "chat_id":      adminID,
                        "text":         text,
                        "parse_mode":   "HTML",
                        "reply_markup": markup,
                })
                if r != nil {
                        if result, ok := r["result"].(map[string]interface{}); ok {
                                if mid, ok := result["message_id"].(float64); ok {
                                        pendingApprovals.Lock()
                                        pendingApprovals.m[traderID][adminID] = int64(mid)
                                        pendingApprovals.Unlock()
                                }
                        }
                }
        }
}

func editApprovalMessages(traderID, text string) {
        pendingApprovals.Lock()
        msgs := pendingApprovals.m[traderID]
        delete(pendingApprovals.m, traderID)
        pendingApprovals.Unlock()

        for adminID, messageID := range msgs {
                tgPost("editMessageText", map[string]interface{}{
                        "chat_id":      adminID,
                        "message_id":   messageID,
                        "text":         text,
                        "parse_mode":   "HTML",
                        "reply_markup": map[string]interface{}{"inline_keyboard": [][]interface{}{}},
                })
        }
}

func handleTgCallback(cb map[string]interface{}) {
        data := getString(cb["data"])
        cbID := getString(cb["id"])
        actor, _ := cb["from"].(map[string]interface{})
        actorName := getString(actor["first_name"])
        if actorName == "" {
                actorName = getString(actor["username"])
        }
        if actorName == "" {
                actorName = "Admin"
        }

        if !strings.Contains(data, ":") {
                tgPost("answerCallbackQuery", map[string]interface{}{"callback_query_id": cbID})
                return
        }

        parts := strings.SplitN(data, ":", 2)
        action, traderID := parts[0], parts[1]

        pendingApprovals.Lock()
        _, exists := pendingApprovals.m[traderID]
        pendingApprovals.Unlock()

        if !exists {
                tgPost("answerCallbackQuery", map[string]interface{}{
                        "callback_query_id": cbID,
                        "text":              "Already handled by another admin.",
                        "show_alert":        true,
                })
                return
        }

        tgPost("answerCallbackQuery", map[string]interface{}{"callback_query_id": cbID})

        trader, err := getTraderByID(traderID)
        if err != nil || trader == nil {
                pendingApprovals.Lock()
                delete(pendingApprovals.m, traderID)
                pendingApprovals.Unlock()
                return
        }

        if action == "approve" {
                approveTrader(traderID)
                editApprovalMessages(traderID, fmt.Sprintf("✅ <b>Approved</b> by <b>%s</b>\n\n📧 %s", actorName, trader.Email))
                log.Printf("Trader %s (%s) approved by %s", traderID, trader.Email, actorName)
        } else if action == "reject" {
                kickTraderSessions(traderID)
                deleteTrader(traderID)
                editApprovalMessages(traderID, fmt.Sprintf("❌ <b>Rejected</b> by <b>%s</b>\n\n📧 %s", actorName, trader.Email))
                log.Printf("Trader %s (%s) rejected by %s", traderID, trader.Email, actorName)
        }
}

// daysLeftStr returns a human-readable subscription status string.
func daysLeftStr(exp *time.Time) string {
        if exp == nil {
                return "∞ no expiry"
        }
        days := int(time.Until(*exp).Hours() / 24)
        if days < 0 {
                return fmt.Sprintf("🔴 expired %dd ago", -days)
        }
        if days == 0 {
                return "🟠 expires today"
        }
        if days <= 7 {
                return fmt.Sprintf("🟡 %dd left", days)
        }
        return fmt.Sprintf("🟢 %dd left (%s)", days, exp.Format("02 Jan 2006"))
}

// fmtTraderLine formats a single trader as a summary line for /users.
func fmtTraderLine(t *Trader) string {
        approved := "✅"
        if !t.Approved {
                approved = "⏳"
        }
        if t.IsExpired() {
                approved = "⏰"
        }
        return fmt.Sprintf("%s <code>%s</code> — %s | ₹%d", approved, t.Email, daysLeftStr(t.ExpiryDate), t.BrokerageSaved)
}

// parseDuration parses strings like 1m, 3m, 6m, 1y, 30d into a time.Duration.
// Returns (duration, "") on success or (0, errMsg) on failure.
func parseDuration(s string) (time.Duration, string) {
        s = strings.ToLower(strings.TrimSpace(s))
        if len(s) < 2 {
                return 0, "Use format like <b>1m</b>, <b>3m</b>, <b>6m</b>, <b>1y</b>, <b>30d</b>"
        }
        unit := s[len(s)-1]
        nStr := s[:len(s)-1]
        n := 0
        for _, c := range nStr {
                if c < '0' || c > '9' {
                        return 0, "Use format like <b>1m</b>, <b>3m</b>, <b>6m</b>, <b>1y</b>, <b>30d</b>"
                }
                n = n*10 + int(c-'0')
        }
        if n <= 0 {
                return 0, "Number must be greater than 0"
        }
        switch unit {
        case 'd':
                return time.Duration(n) * 24 * time.Hour, ""
        case 'm':
                return time.Duration(n*30) * 24 * time.Hour, ""
        case 'y':
                return time.Duration(n*365) * 24 * time.Hour, ""
        }
        return 0, "Unknown unit — use d, m, or y"
}

// countTraderSessions returns how many active sessions the trader has.
func countTraderSessions(traderID string) int {
        count := 0
        sessionStore.RLock()
        for _, sd := range sessionStore.m {
                if sd.TraderID == traderID {
                        count++
                }
        }
        sessionStore.RUnlock()
        return count
}

func handleTgMessage(msg map[string]interface{}) {
        text := getString(msg["text"])
        chat, _ := msg["chat"].(map[string]interface{})
        chatID := ""
        switch v := chat["id"].(type) {
        case float64:
                chatID = fmt.Sprintf("%.0f", v)
        case string:
                chatID = v
        }

        if !isAdminChat(chatID) {
                return
        }

        reply := func(text string) {
                tgPost("sendMessage", map[string]interface{}{
                        "chat_id":    chatID,
                        "text":       text,
                        "parse_mode": "HTML",
                })
        }

        parts := strings.Fields(text)
        if len(parts) == 0 {
                return
        }
        cmd := strings.ToLower(strings.SplitN(parts[0], "@", 2)[0])

        if cmd == "/start" || cmd == "/help" {
                reply("🤖 <b>AKATSUKI Admin Bot</b>\n\n" +
                        "<b>Subscriptions</b>\n" +
                        "/sub &lt;email&gt; &lt;duration&gt; — grant subscription\n" +
                        "  e.g. /sub user@x.com 1m  (1 month)\n" +
                        "       /sub user@x.com 3m  (3 months)\n" +
                        "       /sub user@x.com 1y  (1 year)\n" +
                        "       /sub user@x.com 30d (30 days)\n\n" +
                        "<b>Users</b>\n" +
                        "/users — list all users\n" +
                        "/stats — overall summary\n" +
                        "/info &lt;email&gt; — full details on a user\n" +
                        "/approve &lt;email&gt; — approve pending user\n" +
                        "/kick &lt;email&gt; — force logout (keep access)\n" +
                        "/revoke &lt;email&gt; — lock account & kick sessions\n" +
                        "/resetcreds &lt;email&gt; — wipe Kotak credentials\n" +
                        "/expiry &lt;email&gt; &lt;YYYY-MM-DD&gt; — set exact expiry\n" +
                        "/expire &lt;email&gt; — expire immediately & kick\n" +
                        "/remove &lt;email&gt; — delete user permanently")
                return
        }

        if cmd == "/users" || cmd == "/list" {
                traders, err := listTraders()
                if err != nil {
                        reply("❌ Error: " + err.Error())
                        return
                }
                if len(traders) == 0 {
                        reply("No traders registered.")
                        return
                }
                lines := []string{fmt.Sprintf("👥 <b>Traders (%d)</b>", len(traders))}
                for _, t := range traders {
                        lines = append(lines, fmtTraderLine(t))
                }
                reply(strings.Join(lines, "\n"))
                return
        }

        if cmd == "/stats" {
                traders, err := listTraders()
                if err != nil {
                        reply("❌ Error: " + err.Error())
                        return
                }
                total, active, expired, pending := 0, 0, 0, 0
                totalBrok := 0
                for _, t := range traders {
                        total++
                        totalBrok += t.BrokerageSaved
                        if !t.Approved {
                                pending++
                        } else if t.IsExpired() {
                                expired++
                        } else {
                                active++
                        }
                }
                reply(fmt.Sprintf(
                        "📊 <b>AKATSUKI Stats</b>\n\n"+
                                "👥 Total users: <b>%d</b>\n"+
                                "✅ Active: <b>%d</b>\n"+
                                "⏰ Expired: <b>%d</b>\n"+
                                "⏳ Pending: <b>%d</b>\n"+
                                "💰 Total brokerage saved: <b>₹%d</b>",
                        total, active, expired, pending, totalBrok))
                return
        }

        if len(parts) < 2 {
                reply("Usage: /command &lt;email&gt; [args]")
                return
        }

        email := strings.ToLower(strings.TrimSpace(parts[1]))
        trader, _ := getTraderByEmail(email)

        switch cmd {
        case "/info":
                if trader == nil {
                        reply(fmt.Sprintf("❌ User not found: %s", email))
                        return
                }
                creds := "✅ saved"
                if !trader.HasCredentials {
                        creds = "❌ not set"
                }
                approved := "✅ approved"
                if !trader.Approved {
                        approved = "⏳ pending"
                }
                sessions := countTraderSessions(trader.ID)
                reply(fmt.Sprintf(
                        "👤 <b>User Info</b>\n\n"+
                                "📧 <code>%s</code>\n"+
                                "🆔 <code>%s</code>\n"+
                                "Status: %s\n"+
                                "Subscription: %s\n"+
                                "Kotak creds: %s\n"+
                                "Brokerage saved: ₹%d\n"+
                                "Active sessions: %d",
                        trader.Email, trader.ID, approved,
                        daysLeftStr(trader.ExpiryDate), creds,
                        trader.BrokerageSaved, sessions))

        case "/sub":
                if len(parts) < 3 {
                        reply("Usage: /sub &lt;email&gt; &lt;duration&gt;\nExamples: 1m  3m  6m  1y  30d")
                        return
                }
                if trader == nil {
                        reply(fmt.Sprintf("❌ User not found: <code>%s</code>", email))
                        return
                }
                dur, errMsg := parseDuration(parts[2])
                if errMsg != "" {
                        reply("❌ Invalid duration: " + errMsg)
                        return
                }
                // Extend from current expiry if still valid, else from today.
                base := time.Now()
                if trader.ExpiryDate != nil && trader.ExpiryDate.After(base) {
                        base = *trader.ExpiryDate
                }
                newExp := base.Add(dur)
                setTraderExpiry(trader.ID, newExp)
                approveTrader(trader.ID)
                days := int(dur.Hours() / 24)
                extended := ""
                if trader.ExpiryDate != nil && trader.ExpiryDate.After(time.Now()) {
                        extended = fmt.Sprintf(" (extended from %s)", trader.ExpiryDate.Format("02 Jan 2006"))
                }
                reply(fmt.Sprintf(
                        "✅ <b>Subscription granted</b>\n\n"+
                                "👤 <code>%s</code>\n"+
                                "⏱ +%dd%s\n"+
                                "📅 New expiry: <b>%s</b>\n"+
                                "🟢 %dd remaining",
                        email, days, extended,
                        newExp.Format("02 Jan 2006"),
                        int(time.Until(newExp).Hours()/24)))

        case "/approve":
                if trader == nil {
                        reply(fmt.Sprintf("❌ User not found: %s", email))
                        return
                }
                approveTrader(trader.ID)
                reply(fmt.Sprintf("✅ Approved: <code>%s</code>", email))

        case "/kick":
                if trader == nil {
                        reply(fmt.Sprintf("❌ User not found: %s", email))
                        return
                }
                kickTraderSessions(trader.ID)
                reply(fmt.Sprintf("👟 Sessions kicked: <code>%s</code> (access kept)", email))

        case "/resetcreds":
                if trader == nil {
                        reply(fmt.Sprintf("❌ User not found: %s", email))
                        return
                }
                kickTraderSessions(trader.ID)
                if err := clearTraderCredentials(trader.ID); err != nil {
                        reply(fmt.Sprintf("❌ Error: %s", err.Error()))
                        return
                }
                reply(fmt.Sprintf("🔑 Credentials wiped & sessions kicked: <code>%s</code>\nUser must re-enter Kotak credentials on next login.", email))

        case "/revoke":
                if trader == nil {
                        reply(fmt.Sprintf("❌ User not found: %s", email))
                        return
                }
                kickTraderSessions(trader.ID)
                revokeTrader(trader.ID)
                reply(fmt.Sprintf("🔒 Revoked & kicked: <code>%s</code>", email))

        case "/remove":
                if trader == nil {
                        reply(fmt.Sprintf("❌ User not found: %s", email))
                        return
                }
                kickTraderSessions(trader.ID)
                deleteTrader(trader.ID)
                reply(fmt.Sprintf("🗑️ Deleted: <code>%s</code>", email))

        case "/expire":
                if trader == nil {
                        reply(fmt.Sprintf("❌ User not found: %s", email))
                        return
                }
                yesterday := time.Now().AddDate(0, 0, -1)
                setTraderExpiry(trader.ID, yesterday)
                kickTraderSessions(trader.ID)
                reply(fmt.Sprintf("⏰ Expired & kicked: <code>%s</code>", email))

        case "/expiry":
                if len(parts) < 3 {
                        reply("Usage: /expiry &lt;email&gt; &lt;YYYY-MM-DD&gt;\nFor duration-based, use /sub instead.")
                        return
                }
                if trader == nil {
                        reply(fmt.Sprintf("❌ User not found: %s", email))
                        return
                }
                expDate, err := time.Parse("2006-01-02", parts[2])
                if err != nil {
                        reply("❌ Invalid date. Use YYYY-MM-DD (e.g. 2026-04-30)\nFor duration-based, use /sub instead.")
                        return
                }
                setTraderExpiry(trader.ID, expDate)
                days := int(time.Until(expDate).Hours() / 24)
                reply(fmt.Sprintf("📅 Expiry set: <code>%s</code> → <b>%s</b> (%dd from today)",
                        email, expDate.Format("02 Jan 2006"), days))

        default:
                reply(fmt.Sprintf("Unknown command: %s\nType /help for all commands.", cmd))
        }
}

func isAdminChat(chatID string) bool {
        for _, id := range cfg.TelegramAdminIDs {
                if id == chatID {
                        return true
                }
        }
        return false
}

func telegramPollingLoop() {
        if !cfg.TelegramEnabled {
                return
        }
        log.Printf("Telegram bot started — admins: %v", cfg.TelegramAdminIDs)

        for {
                payload := map[string]interface{}{
                        "offset":          tgOffset,
                        "timeout":         10,
                        "allowed_updates": []string{"callback_query", "message"},
                }
                body, _ := json.Marshal(payload)
                url := fmt.Sprintf("https://api.telegram.org/bot%s/getUpdates", cfg.TelegramBotToken)

                req, _ := http.NewRequest("POST", url, bytes.NewReader(body))
                req.Header.Set("Content-Type", "application/json")

                resp, err := tgClient.Do(req)
                if err != nil {
                        log.Printf("Telegram polling error: %v", err)
                        time.Sleep(5 * time.Second)
                        continue
                }

                data, _ := io.ReadAll(resp.Body)
                resp.Body.Close()

                var result map[string]interface{}
                json.Unmarshal(data, &result)

                if ok, _ := result["ok"].(bool); ok {
                        updates, _ := result["result"].([]interface{})
                        for _, u := range updates {
                                update, _ := u.(map[string]interface{})
                                if id, ok := update["update_id"].(float64); ok {
                                        tgOffset = int64(id) + 1
                                }
                                if cb, ok := update["callback_query"].(map[string]interface{}); ok {
                                        handleTgCallback(cb)
                                }
                                if msg, ok := update["message"].(map[string]interface{}); ok {
                                        handleTgMessage(msg)
                                }
                        }
                }

                time.Sleep(1 * time.Second)
        }
}
