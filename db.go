package main

import (
        "context"
        "fmt"
        "log"
        "strings"
        "time"

        "github.com/google/uuid"
        "github.com/jackc/pgx/v5/pgxpool"
        "golang.org/x/crypto/bcrypt"
)

var dbPool *pgxpool.Pool

func initDB() error {
        if cfg.DatabaseURL == "" {
                return fmt.Errorf("DATABASE_URL is required")
        }
        var err error
        dbPool, err = pgxpool.New(context.Background(), cfg.DatabaseURL)
        if err != nil {
                return fmt.Errorf("failed to create pool: %w", err)
        }

        ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
        defer cancel()
        if err = dbPool.Ping(ctx); err != nil {
                return fmt.Errorf("DB ping failed: %w", err)
        }

        if err = runMigrations(ctx); err != nil {
                return fmt.Errorf("migrations failed: %w", err)
        }

        log.Println("Database initialized")
        return nil
}

func closeDB() {
        if dbPool != nil {
                dbPool.Close()
        }
}

func runMigrations(ctx context.Context) error {
        _, err := dbPool.Exec(ctx, `
                CREATE TABLE IF NOT EXISTS traders (
                        id VARCHAR(36) PRIMARY KEY,
                        email TEXT NOT NULL UNIQUE,
                        password_hash TEXT NOT NULL,
                        access_token TEXT,
                        mobile_number TEXT,
                        mpin TEXT,
                        ucc TEXT,
                        has_credentials BOOLEAN DEFAULT FALSE,
                        brokerage_saved INTEGER NOT NULL DEFAULT 0,
                        approved BOOLEAN NOT NULL DEFAULT TRUE,
                        created_at TIMESTAMP DEFAULT NOW(),
                        expiry_date DATE
                )`)
        if err != nil {
                return err
        }

        for _, col := range []string{
                "ALTER TABLE traders ADD COLUMN IF NOT EXISTS brokerage_saved INTEGER NOT NULL DEFAULT 0",
                "ALTER TABLE traders ADD COLUMN IF NOT EXISTS approved BOOLEAN NOT NULL DEFAULT TRUE",
                "ALTER TABLE traders ADD COLUMN IF NOT EXISTS expiry_date DATE",
        } {
                if _, err := dbPool.Exec(ctx, col); err != nil {
                        log.Printf("Migration warning: %v", err)
                }
        }
        return nil
}

type Trader struct {
        ID             string
        Email          string
        PasswordHash   string
        AccessToken    string
        MobileNumber   string
        Mpin           string
        Ucc            string
        HasCredentials bool
        BrokerageSaved int
        Approved       bool
        ExpiryDate     *time.Time
}

func (t *Trader) ToMap() map[string]interface{} {
        m := map[string]interface{}{
                "id":              t.ID,
                "email":           t.Email,
                "password_hash":   t.PasswordHash,
                "access_token":    t.AccessToken,
                "mobile_number":   t.MobileNumber,
                "mpin":            t.Mpin,
                "ucc":             t.Ucc,
                "has_credentials": t.HasCredentials,
                "brokerage_saved": t.BrokerageSaved,
                "approved":        t.Approved,
        }
        return m
}

func (t *Trader) IsExpired() bool {
        if t.ExpiryDate == nil {
                return false
        }
        return t.ExpiryDate.Before(time.Now().Truncate(24 * time.Hour))
}

func createTrader(email, password string) (*Trader, error) {
        id := uuid.New().String()
        hash, err := bcrypt.GenerateFromPassword([]byte(password), 12)
        if err != nil {
                return nil, err
        }
        autoApprove := !cfg.TelegramEnabled

        ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
        defer cancel()

        _, err = dbPool.Exec(ctx,
                "INSERT INTO traders (id, email, password_hash, approved) VALUES ($1, $2, $3, $4)",
                id, normalizeEmail(email), string(hash), autoApprove)
        if err != nil {
                return nil, err
        }

        return &Trader{
                ID:             id,
                Email:          normalizeEmail(email),
                HasCredentials: false,
                Approved:       autoApprove,
        }, nil
}

func normalizeEmail(email string) string {
        return strings.ToLower(strings.TrimSpace(email))
}

func getTraderByEmail(email string) (*Trader, error) {
        ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
        defer cancel()

        row := dbPool.QueryRow(ctx,
                "SELECT id, email, password_hash, access_token, mobile_number, mpin, ucc, has_credentials, brokerage_saved, approved, expiry_date FROM traders WHERE email = $1",
                normalizeEmail(email))

        return scanTrader(row)
}

func getTraderByID(id string) (*Trader, error) {
        ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
        defer cancel()

        row := dbPool.QueryRow(ctx,
                "SELECT id, email, password_hash, access_token, mobile_number, mpin, ucc, has_credentials, brokerage_saved, approved, expiry_date FROM traders WHERE id = $1",
                id)

        return scanTrader(row)
}

type rowScanner interface {
        Scan(dest ...any) error
}

func scanTrader(row rowScanner) (*Trader, error) {
        var t Trader
        var accessToken, mobileNumber, mpin, ucc *string
        var expiryDate *time.Time

        err := row.Scan(
                &t.ID, &t.Email, &t.PasswordHash,
                &accessToken, &mobileNumber, &mpin, &ucc,
                &t.HasCredentials, &t.BrokerageSaved, &t.Approved,
                &expiryDate,
        )
        if err != nil {
                return nil, err
        }

        if accessToken != nil {
                t.AccessToken = *accessToken
        }
        if mobileNumber != nil {
                t.MobileNumber = *mobileNumber
        }
        if mpin != nil {
                t.Mpin = *mpin
        }
        if ucc != nil {
                t.Ucc = *ucc
        }
        t.ExpiryDate = expiryDate

        return &t, nil
}

func checkPassword(trader *Trader, password string) bool {
        err := bcrypt.CompareHashAndPassword([]byte(trader.PasswordHash), []byte(password))
        return err == nil
}

func saveKotakCredentials(traderID string, creds *KotakCreds) error {
        atEnc, err := encryptAES(creds.AccessToken)
        if err != nil {
                return err
        }
        mobEnc, err := encryptAES(creds.MobileNumber)
        if err != nil {
                return err
        }
        mpinEnc, err := encryptAES(creds.Mpin)
        if err != nil {
                return err
        }
        uccEnc, err := encryptAES(creds.Ucc)
        if err != nil {
                return err
        }

        ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
        defer cancel()

        _, err = dbPool.Exec(ctx,
                `UPDATE traders SET access_token=$1, mobile_number=$2, mpin=$3, ucc=$4, has_credentials=TRUE WHERE id=$5`,
                atEnc, mobEnc, mpinEnc, uccEnc, traderID)
        return err
}

func incrementBrokerageSaved(traderID string, amount int) (int, error) {
        ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
        defer cancel()

        var newAmount int
        err := dbPool.QueryRow(ctx,
                "UPDATE traders SET brokerage_saved = brokerage_saved + $1 WHERE id = $2 RETURNING brokerage_saved",
                amount, traderID).Scan(&newAmount)
        return newAmount, err
}

func approveTrader(traderID string) error {
        ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
        defer cancel()
        _, err := dbPool.Exec(ctx, "UPDATE traders SET approved = TRUE WHERE id = $1", traderID)
        return err
}

func revokeTrader(traderID string) error {
        ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
        defer cancel()
        _, err := dbPool.Exec(ctx, "UPDATE traders SET approved = FALSE WHERE id = $1", traderID)
        return err
}

func deleteTrader(traderID string) error {
        ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
        defer cancel()
        _, err := dbPool.Exec(ctx, "DELETE FROM traders WHERE id = $1", traderID)
        return err
}

func clearTraderCredentials(traderID string) error {
        ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
        defer cancel()
        _, err := dbPool.Exec(ctx,
                "UPDATE traders SET access_token='', mobile_number='', mpin='', ucc='', has_credentials=FALSE WHERE id=$1",
                traderID)
        return err
}

func setTraderExpiry(traderID string, expiry time.Time) error {
        ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
        defer cancel()
        _, err := dbPool.Exec(ctx, "UPDATE traders SET expiry_date = $1 WHERE id = $2", expiry, traderID)
        return err
}

func listTraders() ([]*Trader, error) {
        ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
        defer cancel()

        rows, err := dbPool.Query(ctx,
                "SELECT id, email, password_hash, access_token, mobile_number, mpin, ucc, has_credentials, brokerage_saved, approved, expiry_date FROM traders ORDER BY created_at DESC")
        if err != nil {
                return nil, err
        }
        defer rows.Close()

        var traders []*Trader
        for rows.Next() {
                t, err := scanTrader(rows)
                if err != nil {
                        continue
                }
                traders = append(traders, t)
        }
        return traders, nil
}
