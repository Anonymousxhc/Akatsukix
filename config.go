package main

import (
	"os"
	"strings"
)

var (
	cfg struct {
		DatabaseURL      string
		SessionSecret    string
		EncryptKey       []byte
		TelegramBotToken string
		TelegramAdminIDs []string
		TelegramEnabled  bool
		Port             string
	}
)

func initConfig() {
	cfg.DatabaseURL = os.Getenv("DATABASE_URL")
	cfg.SessionSecret = os.Getenv("SESSION_SECRET")
	if cfg.SessionSecret == "" {
		cfg.SessionSecret = "kotak-scalper-secret-2025"
	}

	key := cfg.SessionSecret
	for len(key) < 32 {
		key += "0"
	}
	cfg.EncryptKey = []byte(key[:32])

	cfg.TelegramBotToken = os.Getenv("TELEGRAM_BOT_TOKEN")
	adminStr := os.Getenv("TELEGRAM_ADMIN_IDS")
	if adminStr != "" {
		for _, id := range strings.Split(adminStr, ",") {
			id = strings.TrimSpace(id)
			if id != "" {
				cfg.TelegramAdminIDs = append(cfg.TelegramAdminIDs, id)
			}
		}
	}
	cfg.TelegramEnabled = cfg.TelegramBotToken != "" && len(cfg.TelegramAdminIDs) > 0

	cfg.Port = os.Getenv("PORT")
	if cfg.Port == "" {
		cfg.Port = "5000"
	}
}
