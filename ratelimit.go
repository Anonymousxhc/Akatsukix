package main

import (
	"net/http"
	"sync"
	"time"

	"github.com/gin-gonic/gin"
)

type ipLimiter struct {
	mu      sync.Mutex
	records map[string][]time.Time
}

var globalLimiter = &ipLimiter{
	records: make(map[string][]time.Time),
}

func (l *ipLimiter) allow(ip string, maxReq int, window time.Duration) bool {
	l.mu.Lock()
	defer l.mu.Unlock()

	now := time.Now()
	cutoff := now.Add(-window)

	times := l.records[ip]
	var recent []time.Time
	for _, t := range times {
		if t.After(cutoff) {
			recent = append(recent, t)
		}
	}

	if len(recent) >= maxReq {
		l.records[ip] = recent
		return false
	}

	l.records[ip] = append(recent, now)
	return true
}

// startLimiterCleanup runs a background goroutine that periodically removes stale
// IP entries from the rate-limiter map, preventing unbounded memory growth.
// FIX: previously the records map grew forever — one entry per unique IP, never freed.
func startLimiterCleanup(window time.Duration) {
	go func() {
		// Run cleanup at twice the window frequency so no entry survives more than 2×window.
		ticker := time.NewTicker(window * 2)
		defer ticker.Stop()
		for range ticker.C {
			cutoff := time.Now().Add(-window)
			globalLimiter.mu.Lock()
			for ip, times := range globalLimiter.records {
				var recent []time.Time
				for _, t := range times {
					if t.After(cutoff) {
						recent = append(recent, t)
					}
				}
				if len(recent) == 0 {
					delete(globalLimiter.records, ip)
				} else {
					globalLimiter.records[ip] = recent
				}
			}
			globalLimiter.mu.Unlock()
		}
	}()
}

func makeRateLimiter(maxReq int, window time.Duration) gin.HandlerFunc {
	return func(c *gin.Context) {
		ip := c.ClientIP()
		if !globalLimiter.allow(ip, maxReq, window) {
			c.JSON(http.StatusTooManyRequests, gin.H{"detail": "Too many attempts. Please wait a moment and try again."})
			c.Abort()
			return
		}
		c.Next()
	}
}

func authRateLimit() gin.HandlerFunc {
	return makeRateLimiter(5, time.Minute)
}
