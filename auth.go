package main

import (
        "log"
        "net/http"
        "strings"

        "github.com/gin-gonic/gin"
)

type authRequest struct {
        Email    string `json:"email"`
        Password string `json:"password"`
}

type credentialsRequest struct {
        AccessToken  string `json:"accessToken"`
        MobileNumber string `json:"mobileNumber"`
        Mpin         string `json:"mpin"`
        Ucc          string `json:"ucc"`
}

type totpRequest struct {
        Totp string `json:"totp"`
}

func handleApprovalStatus(c *gin.Context) {
        email := c.Query("email")
        if email == "" {
                c.JSON(http.StatusBadRequest, gin.H{"detail": "Email required"})
                return
        }
        trader, err := getTraderByEmail(email)
        if err != nil || trader == nil {
                c.JSON(http.StatusOK, gin.H{"status": "not_found"})
                return
        }
        if trader.Approved {
                c.JSON(http.StatusOK, gin.H{"status": "approved"})
                return
        }
        c.JSON(http.StatusOK, gin.H{"status": "pending"})
}

func handleRegister(c *gin.Context) {
        var req authRequest
        if err := c.ShouldBindJSON(&req); err != nil {
                c.JSON(http.StatusBadRequest, gin.H{"detail": "Invalid request"})
                return
        }
        req.Email = strings.TrimSpace(req.Email)
        if req.Email == "" || req.Password == "" {
                c.JSON(http.StatusBadRequest, gin.H{"message": "Email and password required"})
                return
        }
        if len(req.Password) < 6 {
                c.JSON(http.StatusBadRequest, gin.H{"message": "Password must be at least 6 characters"})
                return
        }

        existing, _ := getTraderByEmail(req.Email)
        if existing != nil {
                if !existing.Approved {
                        c.JSON(http.StatusOK, gin.H{"status": "pending", "message": "Your account is still awaiting admin approval."})
                        return
                }
                c.JSON(http.StatusBadRequest, gin.H{"message": "Email already registered"})
                return
        }

        trader, err := createTrader(req.Email, req.Password)
        if err != nil {
                log.Printf("Register error: %v", err)
                c.JSON(http.StatusInternalServerError, gin.H{"message": "Registration failed"})
                return
        }

        if !trader.Approved {
                go sendApprovalRequest(trader.ID, req.Email)
                c.JSON(http.StatusOK, gin.H{
                        "status":  "pending",
                        "message": "Account created. Waiting for admin approval — you will be notified.",
                })
                return
        }

        sid := createSession()
        sessionStore.Lock()
        sessionStore.m[sid].TraderID = trader.ID
        sessionStore.m[sid].ExpiryDate = ""
        sessionStore.Unlock()

        setSessionCookie(c, sid)
        c.JSON(http.StatusOK, gin.H{
                "status":         "success",
                "hasCredentials": false,
                "traderId":       trader.ID,
        })
}

func handleLogin(c *gin.Context) {
        var req authRequest
        if err := c.ShouldBindJSON(&req); err != nil {
                c.JSON(http.StatusBadRequest, gin.H{"detail": "Invalid request"})
                return
        }
        req.Email = strings.TrimSpace(req.Email)
        if req.Email == "" || req.Password == "" {
                c.JSON(http.StatusBadRequest, gin.H{"message": "Email and password required"})
                return
        }

        trader, err := getTraderByEmail(req.Email)
        if err != nil || trader == nil {
                c.JSON(http.StatusUnauthorized, gin.H{"message": "Invalid email or password"})
                return
        }

        if !checkPassword(trader, req.Password) {
                c.JSON(http.StatusUnauthorized, gin.H{"message": "Invalid email or password"})
                return
        }

        if !trader.Approved {
                c.JSON(http.StatusOK, gin.H{"status": "pending"})
                return
        }

        if trader.IsExpired() {
                c.JSON(http.StatusForbidden, gin.H{"detail": "Your account has expired. Contact admin to renew access."})
                return
        }

        sid := createSession()
        sessionStore.Lock()
        sd := sessionStore.m[sid]
        sd.TraderID = trader.ID
        if trader.ExpiryDate != nil {
                sd.ExpiryDate = trader.ExpiryDate.Format("2006-01-02")
        }
        sessionStore.Unlock()

        setSessionCookie(c, sid)
        c.JSON(http.StatusOK, gin.H{
                "status":         "success",
                "hasCredentials": trader.HasCredentials,
                "email":          trader.Email,
                "traderId":       trader.ID,
        })
}

func handleSaveCredentials(c *gin.Context) {
        traderID, ok := requireAuth(c)
        if !ok {
                return
        }

        var req credentialsRequest
        if err := c.ShouldBindJSON(&req); err != nil {
                c.JSON(http.StatusBadRequest, gin.H{"detail": "Invalid request"})
                return
        }

        if req.AccessToken == "" || req.MobileNumber == "" || req.Mpin == "" || req.Ucc == "" {
                c.JSON(http.StatusBadRequest, gin.H{"message": "All credential fields required"})
                return
        }

        creds := &KotakCreds{
                AccessToken:  req.AccessToken,
                MobileNumber: req.MobileNumber,
                Mpin:         req.Mpin,
                Ucc:          req.Ucc,
        }

        if err := saveKotakCredentials(traderID, creds); err != nil {
                log.Printf("Save credentials error: %v", err)
                c.JSON(http.StatusInternalServerError, gin.H{"message": "Failed to save credentials"})
                return
        }

        c.JSON(http.StatusOK, gin.H{"status": "success"})
}

func handleSession(c *gin.Context) {
        _, sd := getSession(c)
        if sd == nil || sd.TraderID == "" {
                c.JSON(http.StatusOK, gin.H{"authenticated": false})
                return
        }

        trader, err := getTraderByID(sd.TraderID)
        if err != nil || trader == nil || trader.IsExpired() || !trader.Approved {
                c.JSON(http.StatusOK, gin.H{"authenticated": false})
                return
        }

        ks := getKotakSession(sd.TraderID)
        kotakConnected := ks != nil && ks.isLoggedIn()
        greeting := ""
        if ks != nil {
                // Read GreetingName under RLock to avoid data race with kotakValidateMpin.
                ks.mu.RLock()
                greeting = ks.GreetingName
                ks.mu.RUnlock()
        }

        c.JSON(http.StatusOK, gin.H{
                "authenticated":  true,
                "email":          trader.Email,
                "hasCredentials": trader.HasCredentials,
                "kotakConnected": kotakConnected,
                "greeting":       greeting,
                "traderId":       trader.ID,
                "brokerageSaved": trader.BrokerageSaved,
        })
}

func handleLogout(c *gin.Context) {
        _, sd := getSession(c)
        if sd != nil && sd.TraderID != "" {
                traderID := sd.TraderID
                stopUserTasks(traderID)
        }
        deleteSession(c)
        c.JSON(http.StatusOK, gin.H{"status": "success"})
}

func handleKotakConnect(c *gin.Context) {
        traderID, ok := requireAuth(c)
        if !ok {
                return
        }

        var req totpRequest
        if err := c.ShouldBindJSON(&req); err != nil || req.Totp == "" {
                c.JSON(http.StatusBadRequest, gin.H{"status": "error", "message": "TOTP required"})
                return
        }

        trader, err := getTraderByID(traderID)
        if err != nil || trader == nil || !trader.HasCredentials {
                c.JSON(http.StatusOK, gin.H{"status": "error", "message": "Kotak credentials not configured"})
                return
        }

        trader_map := trader.ToMap()
        trader_map["access_token"] = trader.AccessToken
        trader_map["mobile_number"] = trader.MobileNumber
        trader_map["mpin"] = trader.Mpin
        trader_map["ucc"] = trader.Ucc

        creds, err := decryptCredentials(trader_map)
        if err != nil {
                c.JSON(http.StatusOK, gin.H{"status": "error", "message": "Failed to decrypt credentials"})
                return
        }

        ks := newKotakSession(traderID, creds)
        setKotakSession(traderID, ks)

        r1, err := kotakLoginTOTP(ks, req.Totp)
        if err != nil {
                removeKotakSession(traderID)
                c.JSON(http.StatusOK, gin.H{"status": "error", "message": err.Error()})
                return
        }
        if getString(r1["status"]) != "success" {
                removeKotakSession(traderID)
                c.JSON(http.StatusOK, r1)
                return
        }

        r2, err := kotakValidateMpin(ks)
        if err != nil {
                removeKotakSession(traderID)
                c.JSON(http.StatusOK, gin.H{"status": "error", "message": err.Error()})
                return
        }

        if getString(r2["status"]) == "success" {
                r2["brokerageSaved"] = trader.BrokerageSaved
                startUserTasks(traderID)
                go preloadInstruments(traderID)
                go warmOrderConnection(ks)
        } else {
                removeKotakSession(traderID)
        }

        c.JSON(http.StatusOK, r2)
}

func handleKotakDisconnect(c *gin.Context) {
        traderID, ok := requireAuth(c)
        if !ok {
                return
        }
        stopUserTasks(traderID)
        c.JSON(http.StatusOK, gin.H{"status": "success"})
}
