package main

import (
        "crypto/rand"
        "encoding/hex"
        "net/http"
        "sync"
        "time"

        "github.com/gin-gonic/gin"
)

const sessionMaxAge = 86400 * time.Second

type SessionData struct {
        TraderID     string
        ExpiryDate   string
        KotakLoggedIn bool
        Created      time.Time
}

var sessionStore = struct {
        sync.RWMutex
        m map[string]*SessionData
}{m: make(map[string]*SessionData)}

func createSession() string {
        b := make([]byte, 32)
        rand.Read(b)
        sid := hex.EncodeToString(b)

        sessionStore.Lock()
        sessionStore.m[sid] = &SessionData{Created: time.Now()}
        sessionStore.Unlock()

        return sid
}

func getSession(c *gin.Context) (string, *SessionData) {
        sid, err := c.Cookie("session_id")
        if err != nil || sid == "" {
                return "", nil
        }

        sessionStore.RLock()
        sd := sessionStore.m[sid]
        sessionStore.RUnlock()

        return sid, sd
}

func setSessionCookie(c *gin.Context, sid string) {
        c.SetCookie("session_id", sid, int(sessionMaxAge.Seconds()), "/", "", false, true)
}

func deleteSession(c *gin.Context) {
        sid, _ := c.Cookie("session_id")
        if sid != "" {
                sessionStore.Lock()
                delete(sessionStore.m, sid)
                sessionStore.Unlock()
        }
        c.SetCookie("session_id", "", -1, "/", "", false, true)
}

func sessionCleanupLoop() {
        ticker := time.NewTicker(time.Hour)
        defer ticker.Stop()

        for range ticker.C {
                now := time.Now()
                var expired []string

                sessionStore.RLock()
                for sid, sd := range sessionStore.m {
                        if now.Sub(sd.Created) > sessionMaxAge {
                                expired = append(expired, sid)
                        }
                }
                sessionStore.RUnlock()

                if len(expired) > 0 {
                        sessionStore.Lock()
                        for _, sid := range expired {
                                delete(sessionStore.m, sid)
                        }
                        sessionStore.Unlock()
                }

                refreshSessionExpiries()
        }
}

func refreshSessionExpiries() {
        var toRefresh []struct {
                sid      string
                traderID string
        }

        sessionStore.RLock()
        for sid, sd := range sessionStore.m {
                if sd.TraderID != "" {
                        toRefresh = append(toRefresh, struct {
                                sid      string
                                traderID string
                        }{sid, sd.TraderID})
                }
        }
        sessionStore.RUnlock()

        for _, item := range toRefresh {
                trader, err := getTraderByID(item.traderID)
                if err != nil || trader == nil {
                        sessionStore.Lock()
                        delete(sessionStore.m, item.sid)
                        sessionStore.Unlock()
                        continue
                }

                sessionStore.Lock()
                if sd, ok := sessionStore.m[item.sid]; ok {
                        if trader.ExpiryDate != nil {
                                sd.ExpiryDate = trader.ExpiryDate.Format("2006-01-02")
                        } else {
                                sd.ExpiryDate = ""
                        }
                }
                sessionStore.Unlock()
        }
}

func requireAuth(c *gin.Context) (string, bool) {
        _, sd := getSession(c)
        if sd == nil || sd.TraderID == "" {
                c.JSON(http.StatusUnauthorized, gin.H{"detail": "Not authenticated"})
                return "", false
        }
        if sd.ExpiryDate != "" {
                exp, err := time.Parse("2006-01-02", sd.ExpiryDate)
                if err == nil && exp.Before(time.Now().Truncate(24*time.Hour)) {
                        c.JSON(http.StatusForbidden, gin.H{"detail": "Subscription expired. Contact admin to renew."})
                        return "", false
                }
        }
        return sd.TraderID, true
}

func requireKotak(c *gin.Context) (*KotakSession, bool) {
        traderID, ok := requireAuth(c)
        if !ok {
                return nil, false
        }
        ks := getKotakSession(traderID)
        // FIX: use isLoggedIn() which holds RLock — reading LoggedIn directly is a data race.
        if ks == nil || !ks.isLoggedIn() {
                c.JSON(http.StatusUnauthorized, gin.H{"detail": "Kotak not connected"})
                return nil, false
        }
        return ks, true
}

func kickTraderSessions(traderID string) {
        var toDelete []string

        sessionStore.RLock()
        for sid, sd := range sessionStore.m {
                if sd.TraderID == traderID {
                        toDelete = append(toDelete, sid)
                }
        }
        sessionStore.RUnlock()

        sessionStore.Lock()
        for _, sid := range toDelete {
                delete(sessionStore.m, sid)
        }
        sessionStore.Unlock()

        stopUserTasks(traderID)
}
