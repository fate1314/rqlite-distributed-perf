package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"math"
	"math/rand"
	"net/http"
	"os"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

type BenchResult struct {
	Label       string  `json:"label"`
	Workload    string  `json:"workload"`
	Level       string  `json:"level"`
	TargetMode  string  `json:"target_mode"`
	Concurrency int     `json:"concurrency"`
	BatchSize   int     `json:"batch_size"`
	PayloadSize int     `json:"payload_size"`
	DurationSec float64 `json:"duration_sec"`
	TotalOps    int64   `json:"total_ops"`
	TotalReqs   int64   `json:"total_reqs"`
	Errors      int64   `json:"errors"`
	OPS         float64 `json:"ops_per_sec"`
	RPS         float64 `json:"reqs_per_sec"`
	AvgMs       float64 `json:"avg_ms"`
	P50Ms       float64 `json:"p50_ms"`
	P95Ms       float64 `json:"p95_ms"`
	P99Ms       float64 `json:"p99_ms"`
	MaxMs       float64 `json:"max_ms"`
}

func httpClient(conns int) *http.Client {
	tr := &http.Transport{
		MaxIdleConns:        conns * 2,
		MaxIdleConnsPerHost: conns * 2,
		MaxConnsPerHost:     conns * 2,
		IdleConnTimeout:     90 * time.Second,
		DisableCompression:  false,
	}
	return &http.Client{
		Transport: tr,
		Timeout:   30 * time.Second,
	}
}

func postJSON(client *http.Client, url string, payload []byte) error {
	resp, err := client.Post(url, "application/json", bytes.NewReader(payload))
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return err
	}
	if resp.StatusCode != 200 {
		return fmt.Errorf("status %d: %s", resp.StatusCode, string(body))
	}
	if bytes.Contains(body, []byte(`"error":`)) {
		return fmt.Errorf("db error: %s", string(body))
	}
	return nil
}

func initSchema(client *http.Client, leaderURL string, preloadRows int, payloadSize int) error {
	stmts := []string{
		"DROP TABLE IF EXISTS kv_bench",
		"CREATE TABLE kv_bench (id INTEGER PRIMARY KEY, k TEXT NOT NULL, val TEXT NOT NULL, updated_at INTEGER NOT NULL)",
		"CREATE INDEX IF NOT EXISTS idx_kv_k ON kv_bench(k)",
	}
	b, _ := json.Marshal(stmts)
	if err := postJSON(client, leaderURL+"/db/execute?transaction", b); err != nil {
		return fmt.Errorf("create table: %w", err)
	}
	if preloadRows <= 0 {
		return nil
	}
	pad := strings.Repeat("x", payloadSize)
	const chunk = 200
	for start := 1; start <= preloadRows; start += chunk {
		end := start + chunk - 1
		if end > preloadRows {
			end = preloadRows
		}
		batch := make([][]any, 0, end-start+1)
		now := time.Now().UnixNano()
		for i := start; i <= end; i++ {
			batch = append(batch, []any{
				"INSERT INTO kv_bench(id, k, val, updated_at) VALUES(?, ?, ?, ?)",
				i, fmt.Sprintf("key_%08d", i), pad, now,
			})
		}
		pb, _ := json.Marshal(batch)
		if err := postJSON(client, leaderURL+"/db/execute?transaction", pb); err != nil {
			return fmt.Errorf("preload [%d..%d]: %w", start, end, err)
		}
	}
	return nil
}

func percentile(sorted []float64, p float64) float64 {
	if len(sorted) == 0 {
		return 0
	}
	idx := int(math.Ceil(p/100.0*float64(len(sorted)))) - 1
	if idx < 0 {
		idx = 0
	}
	if idx >= len(sorted) {
		idx = len(sorted) - 1
	}
	return sorted[idx]
}

func main() {
	var (
		label       = flag.String("label", "baseline", "Experiment label")
		nodesStr    = flag.String("nodes", "http://127.0.0.1:4001", "Comma-separated node HTTP URLs (first is leader)")
		targetMode  = flag.String("target", "leader", "Target mode: leader | all | followers")
		workload    = flag.String("workload", "write", "Workload: write | update | read | mixed")
		level       = flag.String("level", "weak", "Read consistency level: none | weak | strong | linearizable")
		freshness   = flag.String("freshness", "", "Optional freshness for none reads, e.g. 5s")
		concurrency = flag.Int("concurrency", 16, "Number of concurrent workers")
		durationSec = flag.Int("duration", 15, "Benchmark duration in seconds")
		batchSize   = flag.Int("batch", 1, "SQL statements per HTTP write request")
		payloadSize = flag.Int("payload", 128, "Payload size in bytes")
		preload     = flag.Int("preload", 10000, "Initial rows to preload (0 to skip init)")
		skipInit    = flag.Bool("skip-init", false, "Skip dropping/recreating table")
		readRatio   = flag.Float64("read-ratio", 0.8, "Read ratio for mixed workload")
		outJSON     = flag.String("out", "", "Append JSON result line to file")
	)
	flag.Parse()

	nodes := strings.Split(*nodesStr, ",")
	for i := range nodes {
		nodes[i] = strings.TrimSpace(nodes[i])
	}
	leaderURL := nodes[0]

	var targetNodes []string
	switch *targetMode {
	case "leader":
		targetNodes = []string{leaderURL}
	case "all":
		targetNodes = nodes
	case "followers":
		if len(nodes) > 1 {
			targetNodes = nodes[1:]
		} else {
			targetNodes = nodes
		}
	default:
		targetNodes = []string{leaderURL}
	}

	client := httpClient(*concurrency + 8)
	if !*skipInit {
		if err := initSchema(client, leaderURL, *preload, *payloadSize); err != nil {
			fmt.Fprintf(os.Stderr, "Init schema error: %v\n", err)
			os.Exit(1)
		}
	}

	pad := strings.Repeat("v", *payloadSize)
	var (
		totalOps  int64
		totalReqs int64
		totalErrs int64
		idCounter int64 = time.Now().UnixMicro()
	)

	latCh := make(chan float64, 500000)
	var wg sync.WaitGroup
	deadline := time.Now().Add(time.Duration(*durationSec) * time.Second)
	startTime := time.Now()

	for w := 0; w < *concurrency; w++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			rng := rand.New(rand.NewSource(time.Now().UnixNano() + int64(workerID)*7919))
			reqIdx := workerID
			for time.Now().Before(deadline) {
				nodeURL := targetNodes[reqIdx%len(targetNodes)]
				reqIdx++

				doRead := false
				switch *workload {
				case "read":
					doRead = true
				case "mixed":
					if rng.Float64() < *readRatio {
						doRead = true
					}
				}

				t0 := time.Now()
				var err error
				var ops int64 = 1

				if doRead {
					id := rng.Intn(*preload) + 1
					q := [][]any{{"SELECT id, k, val, updated_at FROM kv_bench WHERE id = ?", id}}
					b, _ := json.Marshal(q)
					url := fmt.Sprintf("%s/db/query?level=%s", nodeURL, *level)
					if *freshness != "" && *level == "none" {
						url += "&freshness=" + *freshness
					}
					err = postJSON(client, url, b)
				} else if *workload == "update" {
					stmts := make([][]any, 0, *batchSize)
					now := time.Now().UnixNano()
					for i := 0; i < *batchSize; i++ {
						id := rng.Intn(*preload) + 1
						stmts = append(stmts, []any{
							"UPDATE kv_bench SET val = ?, updated_at = ? WHERE id = ?",
							pad, now, id,
						})
					}
					b, _ := json.Marshal(stmts)
					url := leaderURL + "/db/execute"
					if *batchSize > 1 {
						url += "?transaction"
					}
					err = postJSON(client, url, b)
					ops = int64(*batchSize)
				} else {
					stmts := make([][]any, 0, *batchSize)
					now := time.Now().UnixNano()
					for i := 0; i < *batchSize; i++ {
						id := atomic.AddInt64(&idCounter, 1)
						stmts = append(stmts, []any{
							"INSERT INTO kv_bench(id, k, val, updated_at) VALUES(?, ?, ?, ?)",
							id, fmt.Sprintf("key_%08d", id), pad, now,
						})
					}
					b, _ := json.Marshal(stmts)
					url := leaderURL + "/db/execute"
					if *batchSize > 1 {
						url += "?transaction"
					}
					err = postJSON(client, url, b)
					ops = int64(*batchSize)
				}

				elapsedMs := float64(time.Since(t0).Microseconds()) / 1000.0
				if err != nil {
					atomic.AddInt64(&totalErrs, 1)
				} else {
					atomic.AddInt64(&totalReqs, 1)
					atomic.AddInt64(&totalOps, ops)
					select {
					case latCh <- elapsedMs:
					default:
					}
				}
			}
		}(w)
	}

	wg.Wait()
	elapsed := time.Since(startTime).Seconds()
	close(latCh)

	lats := make([]float64, 0, len(latCh))
	var sum float64
	for v := range latCh {
		lats = append(lats, v)
		sum += v
	}
	sort.Float64s(lats)

	var avg, maxV float64
	if len(lats) > 0 {
		avg = sum / float64(len(lats))
		maxV = lats[len(lats)-1]
	}

	res := BenchResult{
		Label:       *label,
		Workload:    *workload,
		Level:       *level,
		TargetMode:  *targetMode,
		Concurrency: *concurrency,
		BatchSize:   *batchSize,
		PayloadSize: *payloadSize,
		DurationSec: math.Round(elapsed*100) / 100,
		TotalOps:    totalOps,
		TotalReqs:   totalReqs,
		Errors:      totalErrs,
		OPS:         math.Round((float64(totalOps)/elapsed)*100) / 100,
		RPS:         math.Round((float64(totalReqs)/elapsed)*100) / 100,
		AvgMs:       math.Round(avg*1000) / 1000,
		P50Ms:       math.Round(percentile(lats, 50)*1000) / 1000,
		P95Ms:       math.Round(percentile(lats, 95)*1000) / 1000,
		P99Ms:       math.Round(percentile(lats, 99)*1000) / 1000,
		MaxMs:       math.Round(maxV*1000) / 1000,
	}

	jb, _ := json.Marshal(res)
	fmt.Println(string(jb))

	if *outJSON != "" {
		f, err := os.OpenFile(*outJSON, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0644)
		if err == nil {
			f.Write(jb)
			f.WriteString("\n")
			f.Close()
		}
	}
}
