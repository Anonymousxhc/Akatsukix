package main

import (
        "context"
        "log"
        "net/http"
        "os"
        "os/signal"
        "syscall"
        "time"

        "github.com/gin-gonic/gin"
)

func main() {
        initConfig()

        log.SetFlags(log.Ldate | log.Ltime | log.Lshortfile)

        if err := initDB(); err != nil {
                log.Fatalf("Database init failed: %v", err)
        }
        defer closeDB()

        go sessionCleanupLoop()
        go telegramPollingLoop()
        startLimiterCleanup(time.Minute) // FIX: prevent unbounded IP rate-limiter map growth

        gin.SetMode(gin.ReleaseMode)
        r := gin.New()
        r.Use(gin.Logger())
        r.Use(gin.Recovery())

        r.Static("/static", "./static")
        r.StaticFile("/favicon.ico", "./static/favicon.ico")
        r.StaticFile("/sw.js", "./static/sw.js")
        r.NoRoute(func(c *gin.Context) {
                if !startsWithAPI(c.Request.URL.Path) {
                        c.File("./static/index.html")
                } else {
                        c.JSON(http.StatusNotFound, gin.H{"detail": "Not found"})
                }
        })

        r.GET("/", func(c *gin.Context) {
                c.Header("Cache-Control", "no-cache, no-store, must-revalidate")
                c.Header("Pragma", "no-cache")
                c.Header("Expires", "0")
                c.File("./static/index.html")
        })

        api := r.Group("/api")
        {
                auth := api.Group("/auth")
                {
                        auth.POST("/register", authRateLimit(), handleRegister)
                        auth.POST("/login", authRateLimit(), handleLogin)
                        auth.POST("/credentials", handleSaveCredentials)
                        auth.GET("/session", handleSession)
                        auth.POST("/logout", handleLogout)
                        auth.GET("/approval-status", handleApprovalStatus)
                }

                kotak := api.Group("/kotak")
                {
                        kotak.POST("/connect", authRateLimit(), handleKotakConnect)
                        kotak.POST("/disconnect", handleKotakDisconnect)
                }

                api.GET("/spot/:idx", handleSpot)
                api.GET("/expiries/:idx", handleExpiries)
                api.GET("/option-chain/:idx", handleOptionChain)
                api.POST("/order/fast", handleFastOrder)
                api.POST("/order/quick", handleQuickOrder)
                api.POST("/order/cancel", handleCancelOrder)
                api.POST("/order/close-all", handleCloseAll)
                api.GET("/orderbook", handleOrderbook)
                api.GET("/positions", handlePositions)
                api.POST("/ltp", handleLtp)
                api.GET("/limits", handleLimits)
                api.GET("/hsm-creds", handleHsmCreds)
                api.POST("/reload/:idx", handleReload)
        }

        r.GET("/ws", handleWebSocket)

        srv := &http.Server{
                Addr:         "0.0.0.0:" + cfg.Port,
                Handler:      r,
                ReadTimeout:  30 * time.Second,
                WriteTimeout: 60 * time.Second,
                IdleTimeout:  120 * time.Second,
        }

        go func() {
                log.Printf("AKATSUKI Go server starting on 0.0.0.0:%s", cfg.Port)
                if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
                        log.Fatalf("Server error: %v", err)
                }
        }()

        quit := make(chan os.Signal, 1)
        signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
        <-quit

        log.Println("Shutting down...")
        stopAllTasks()

        ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
        defer cancel()
        if err := srv.Shutdown(ctx); err != nil {
                log.Printf("Server shutdown error: %v", err)
        }
        log.Println("Server stopped.")
}

func startsWithAPI(path string) bool {
        return len(path) >= 4 && path[:4] == "/api"
}
