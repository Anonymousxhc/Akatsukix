package main

import (
        "encoding/csv"
        "fmt"
        "io"
        "log"
        "math"
        "net/http"
        "os"
        "path/filepath"
        "strconv"
        "strings"
        "sync"
        "time"
)

type optionInfo struct {
        Ts     string
        Symbol string
        Seg    string
        Lot    int
}

type strikeData map[string]*optionInfo

type optionsDB struct {
        sync.RWMutex
        db         map[string]map[string]map[float64]strikeData
        expiryList map[string][]expiryEntry
}

type expiryEntry struct {
        Date  time.Time
        Label string
}

var optDB = &optionsDB{
        db:         make(map[string]map[string]map[float64]strikeData),
        expiryList: make(map[string][]expiryEntry),
}

type spotCache struct {
        sync.RWMutex
        prices map[string]struct {
                Price   float64
                Updated time.Time
        }
}

var spotCacheStore = &spotCache{
        prices: make(map[string]struct {
                Price   float64
                Updated time.Time
        }),
}

func getSpotCache(idx string) float64 {
        spotCacheStore.RLock()
        entry, ok := spotCacheStore.prices[strings.ToUpper(idx)]
        spotCacheStore.RUnlock()
        if !ok || time.Since(entry.Updated) > 3*time.Second {
                return 0
        }
        return entry.Price
}

func setSpotCache(idx string, price float64) {
        spotCacheStore.Lock()
        spotCacheStore.prices[strings.ToUpper(idx)] = struct {
                Price   float64
                Updated time.Time
        }{price, time.Now()}
        spotCacheStore.Unlock()
}

var csvCacheFiles = struct {
        sync.RWMutex
        m map[string]string
}{m: make(map[string]string)}


func formatExpiryLabel(d time.Time) string {
        ms := []string{"JAN", "FEB", "MAR", "APR", "MAY", "JUN", "JUL", "AUG", "SEP", "OCT", "NOV", "DEC"}
        return fmt.Sprintf("%02d-%s-%d", d.Day(), ms[d.Month()-1], d.Year())
}

func buildOptionsDB(indexName string) {
        key := strings.ToUpper(indexName)
        csvKey := "nse_fo"
        if key == "SENSEX" || key == "BANKEX" {
                csvKey = "bse_fo"
        }

        csvCacheFiles.RLock()
        csvPath := csvCacheFiles.m[csvKey]
        csvCacheFiles.RUnlock()

        if csvPath == "" {
                log.Printf("[%s] No CSV cached for %s", key, csvKey)
                return
        }

        t0 := time.Now()
        log.Printf("[%s] Parsing CSV: %s", key, csvPath)

        f, err := os.Open(csvPath)
        if err != nil {
                log.Printf("[%s] CSV open error: %v", key, err)
                return
        }
        defer f.Close()

        r := csv.NewReader(f)
        r.TrimLeadingSpace = true

        header, err := r.Read()
        if err != nil {
                log.Printf("[%s] CSV header error: %v", key, err)
                return
        }

        colIdx := make(map[string]int)
        for i, col := range header {
                col = strings.TrimSpace(strings.ReplaceAll(col, ";", ""))
                colIdx[col] = i
        }

        needed := []string{"pSymbol", "pExchSeg", "pTrdSymbol", "pOptionType", "lLotSize", "pSymbolName", "pInstType", "dStrikePrice", "pScripRefKey"}
        for _, n := range needed {
                if _, ok := colIdx[n]; !ok {
                        log.Printf("[%s] Missing column: %s", key, n)
                }
        }

        db := make(map[string]map[float64]strikeData)
        expirySet := make(map[string]time.Time)
        today := time.Now().Truncate(24 * time.Hour)
        count := 0
        for {
                row, err := r.Read()
                if err == io.EOF {
                        break
                }
                if err != nil {
                        continue
                }

                getCol := func(name string) string {
                        i, ok := colIdx[name]
                        if !ok || i >= len(row) {
                                return ""
                        }
                        return strings.TrimSpace(row[i])
                }

                symName := strings.ToUpper(getCol("pSymbolName"))
                if symName != key {
                        continue
                }

                optType := strings.TrimSpace(getCol("pOptionType"))
                if optType != "CE" && optType != "PE" {
                        continue
                }

                if key == "NIFTY" || key == "BANKNIFTY" || key == "FINNIFTY" {
                        instType := strings.ToUpper(strings.TrimSpace(getCol("pInstType")))
                        if instType != "OPTIDX" {
                                continue
                        }
                }

                ts := strings.ToUpper(strings.TrimSpace(getCol("pTrdSymbol")))
                strikePriceRaw := getCol("dStrikePrice")
                strikeRaw, err := strconv.ParseFloat(strikePriceRaw, 64)
                if err != nil || strikeRaw <= 0 {
                        continue
                }
                strike := strikeRaw / 100.0

                // Parse expiry from pScripRefKey: {SYM}{DD}{MON}{YY}{strike}.{optType}
                // e.g. NIFTY21APR2628950.00PE, SENSEX25MAR2672500.00CE
                scripRef := strings.ToUpper(strings.TrimSpace(getCol("pScripRefKey")))
                prefix := strings.ToUpper(key)
                if !strings.HasPrefix(scripRef, prefix) || len(scripRef) <= len(prefix)+6 {
                        continue
                }
                datePart := scripRef[len(prefix) : len(prefix)+7] // e.g. "21APR26"
                scripMonthMap := map[string]time.Month{
                        "JAN": 1, "FEB": 2, "MAR": 3, "APR": 4, "MAY": 5, "JUN": 6,
                        "JUL": 7, "AUG": 8, "SEP": 9, "OCT": 10, "NOV": 11, "DEC": 12,
                }
                day, e1 := strconv.Atoi(datePart[:2])
                month, mOK := scripMonthMap[datePart[2:5]]
                yr, e2 := strconv.Atoi(datePart[5:7])
                if e1 != nil || !mOK || e2 != nil {
                        continue
                }
                d := time.Date(2000+yr, month, day, 0, 0, 0, 0, time.UTC)
                if d.Year() < 2025 || d.Year() > 2030 {
                        continue
                }

                label := formatExpiryLabel(d)

                lotRaw := getCol("lLotSize")
                lot, err := strconv.Atoi(lotRaw)
                if err != nil || lot <= 0 {
                        lot = 1
                }

                if _, ok := db[label]; !ok {
                        db[label] = make(map[float64]strikeData)
                }
                if _, ok := db[label][strike]; !ok {
                        db[label][strike] = make(strikeData)
                }

                db[label][strike][optType] = &optionInfo{
                        Ts:     ts,
                        Symbol: getCol("pSymbol"),
                        Seg:    getCol("pExchSeg"),
                        Lot:    lot,
                }

                if !d.Before(today) {
                        expirySet[label] = d
                }
                count++
        }

        var expiries []expiryEntry
        for label, d := range expirySet {
                expiries = append(expiries, expiryEntry{Date: d, Label: label})
        }
        sortExpiries(expiries)

        optDB.Lock()
        optDB.db[key] = db
        optDB.expiryList[key] = expiries
        optDB.Unlock()

        elapsed := time.Since(t0)
        log.Printf("[%s] DB built: %d expiries, %d rows, %v", key, len(expiries), count, elapsed)
}

func sortExpiries(expiries []expiryEntry) {
        for i := 1; i < len(expiries); i++ {
                for j := i; j > 0 && expiries[j].Date.Before(expiries[j-1].Date); j-- {
                        expiries[j], expiries[j-1] = expiries[j-1], expiries[j]
                }
        }
}

func getExpiries(indexName string) map[string]interface{} {
        key := strings.ToUpper(indexName)
        optDB.RLock()
        lst := optDB.expiryList[key]
        optDB.RUnlock()

        today := time.Now().Truncate(24 * time.Hour)
        nearest := ""
        for _, e := range lst {
                if !e.Date.Before(today) {
                        nearest = e.Label
                        break
                }
        }

        expiries := make([]map[string]interface{}, 0, len(lst))
        for _, e := range lst {
                expiries = append(expiries, map[string]interface{}{
                        "label":      e.Label,
                        "is_nearest": e.Label == nearest,
                })
        }

        return map[string]interface{}{"expiries": expiries, "index": key}
}

func queryChainFast(indexName string, spot float64, numStrikes int, expiryLabel string) map[string]interface{} {
        key := strings.ToUpper(indexName)

        optDB.RLock()
        db := optDB.db[key]
        expList := optDB.expiryList[key]
        optDB.RUnlock()

        if db == nil {
                return map[string]interface{}{"error": fmt.Sprintf("No data for %s. Loading...", key)}
        }

        today := time.Now().Truncate(24 * time.Hour)
        targetLabel := expiryLabel
        if targetLabel == "" {
                for _, e := range expList {
                        if !e.Date.Before(today) {
                                targetLabel = e.Label
                                break
                        }
                }
        }
        if targetLabel == "" && len(expList) > 0 {
                targetLabel = expList[0].Label
        }
        if targetLabel == "" {
                return map[string]interface{}{"error": fmt.Sprintf("No expiries for %s", key)}
        }

        strikesData := db[targetLabel]
        if strikesData == nil {
                return map[string]interface{}{"error": fmt.Sprintf("No data for %s %s", key, targetLabel)}
        }

        allStrikes := sortedStrikes(strikesData)
        if len(allStrikes) == 0 {
                return map[string]interface{}{"error": "No strikes"}
        }

        stepMap := map[string]float64{
                "NIFTY": 50, "BANKNIFTY": 100, "SENSEX": 100, "FINNIFTY": 50,
        }
        step := stepMap[key]
        if step == 0 {
                step = 50
        }

        atm := closestStrike(allStrikes, spot)
        atmIdx := indexOf(allStrikes, atm)

        start := atmIdx - numStrikes
        if start < 0 {
                start = 0
        }
        end := atmIdx + numStrikes + 1
        if end > len(allStrikes) {
                end = len(allStrikes)
        }
        selected := allStrikes[start:end]

        lotSize := 1
        chain := make([]map[string]interface{}, 0, len(selected))
        for _, strike := range selected {
                row := map[string]interface{}{
                        "strike": strike,
                        "is_atm": math.Abs(strike-atm) < step/2,
                }
                sdata := strikesData[strike]
                for _, ot := range []string{"CE", "PE"} {
                        p := strings.ToLower(ot)
                        info := sdata[ot]
                        if info != nil {
                                row[p+"_ts"] = info.Ts
                                row[p+"_symbol"] = info.Symbol
                                row[p+"_seg"] = info.Seg
                                row[p+"_lot"] = info.Lot
                                if lotSize == 1 {
                                        lotSize = info.Lot
                                }
                        } else {
                                row[p+"_ts"] = ""
                                row[p+"_symbol"] = ""
                                row[p+"_seg"] = ""
                                row[p+"_lot"] = 1
                        }
                }
                chain = append(chain, row)
        }

        return map[string]interface{}{
                "atm_strike":   atm,
                "spot_price":   spot,
                "chain":        chain,
                "index":        key,
                "expiry":       targetLabel,
                "total_strikes": len(allStrikes),
                "step":         step,
                "lot_size":     lotSize,
        }
}

func closestStrike(strikes []float64, spot float64) float64 {
        best := strikes[0]
        bestDiff := math.Abs(strikes[0] - spot)
        for _, s := range strikes[1:] {
                diff := math.Abs(s - spot)
                if diff < bestDiff {
                        bestDiff = diff
                        best = s
                }
        }
        return best
}

func indexOf(strikes []float64, target float64) int {
        for i, s := range strikes {
                if s == target {
                        return i
                }
        }
        return 0
}

func sortedStrikes(m map[float64]strikeData) []float64 {
        strikes := make([]float64, 0, len(m))
        for k := range m {
                strikes = append(strikes, k)
        }
        for i := 1; i < len(strikes); i++ {
                for j := i; j > 0 && strikes[j] < strikes[j-1]; j-- {
                        strikes[j], strikes[j-1] = strikes[j-1], strikes[j]
                }
        }
        return strikes
}

func downloadCSV(ks *KotakSession, indexName string) error {
        key := strings.ToUpper(indexName)
        csvKey := "nse_fo"
        if key == "SENSEX" || key == "BANKEX" {
                csvKey = "bse_fo"
        }

        dataDir := "./data"
        os.MkdirAll(dataDir, 0755)

        today := time.Now().Format("2006-01-02")
        filePath := filepath.Join(dataDir, csvKey+"_"+today+".csv")

        if info, err := os.Stat(filePath); err == nil && info.Size() > 1000 {
                csvCacheFiles.Lock()
                csvCacheFiles.m[csvKey] = filePath
                csvCacheFiles.Unlock()
                log.Printf("CSV cache hit: %s (%.1fMB)", filePath, float64(info.Size())/(1024*1024))
                return nil
        }

        paths, err := kotakFetchScripPaths(ks)
        if err != nil {
                return fmt.Errorf("scrip paths error: %w", err)
        }

        var targetURL string
        for _, p := range paths {
                if strings.Contains(p, csvKey) {
                        targetURL = p
                        break
                }
        }
        if targetURL == "" {
                return fmt.Errorf("no CSV path found for %s", csvKey)
        }

        log.Printf("Downloading %s from %s...", csvKey, targetURL[:min(80, len(targetURL))])

        resp, err := httpClient.Get(targetURL)
        if err != nil {
                return fmt.Errorf("download error: %w", err)
        }
        defer resp.Body.Close()

        if resp.StatusCode != http.StatusOK {
                return fmt.Errorf("download failed: HTTP %d", resp.StatusCode)
        }

        body, err := io.ReadAll(resp.Body)
        if err != nil {
                return err
        }

        text := string(body)
        if len(text) < 100 || strings.HasPrefix(strings.TrimSpace(text), "<?xml") {
                return fmt.Errorf("invalid CSV data")
        }

        firstNL := strings.Index(text, "\n")
        if firstNL > 0 {
                headerLine := text[:firstNL]
                rest := text[firstNL+1:]
                cols := strings.Split(headerLine, ",")
                for i, c := range cols {
                        cols[i] = strings.TrimSpace(strings.ReplaceAll(c, ";", ""))
                }
                text = strings.Join(cols, ",") + "\n" + rest
        }

        if err := os.WriteFile(filePath, []byte(text), 0644); err != nil {
                return err
        }

        info, _ := os.Stat(filePath)
        log.Printf("Saved %s: %.1fMB", csvKey, float64(info.Size())/(1024*1024))

        csvCacheFiles.Lock()
        csvCacheFiles.m[csvKey] = filePath
        csvCacheFiles.Unlock()

        entries, _ := os.ReadDir(dataDir)
        for _, e := range entries {
                if strings.HasPrefix(e.Name(), csvKey) && !strings.Contains(e.Name(), today) {
                        os.Remove(filepath.Join(dataDir, e.Name()))
                }
        }

        return nil
}

func preloadInstruments(traderID string) {
        time.Sleep(500 * time.Millisecond)

        ks := getKotakSession(traderID)
        // FIX: use isLoggedIn() — previously read LoggedIn without lock (data race).
        if ks == nil || !ks.isLoggedIn() {
                return
        }

        indices := []string{"NIFTY", "BANKNIFTY", "SENSEX"}
        for _, idx := range indices {
                if err := downloadCSV(ks, idx); err != nil {
                        log.Printf("[%s] CSV download error for %s: %v", traderID, idx, err)
                        continue
                }

                buildOptionsDB(idx)

                optDB.RLock()
                hasDB := len(optDB.db[idx]) > 0
                hasExpiry := len(optDB.expiryList[idx]) > 0
                optDB.RUnlock()

                if hasDB && hasExpiry {
                        broadcastToUser(traderID, map[string]interface{}{
                                "type":  "instruments_ready",
                                "index": idx,
                        })
                } else {
                        log.Printf("[%s] %s preload: no instruments built", traderID, idx)
                }

                time.Sleep(200 * time.Millisecond)
        }

        log.Printf("[%s] Instruments preload complete", traderID)
}
