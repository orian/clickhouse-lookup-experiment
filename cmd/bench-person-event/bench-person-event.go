package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"math"
	"sort"
	"sync"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	"github.com/google/uuid"
)

type BenchConfig struct {
	ClickHouseURL string
	NumRows       int
	NumWorkers    int
}

type PersonEvent struct {
	TeamID    int32
	PersonID  uuid.UUID
	EventName string
}

type BenchResult struct {
	Latencies     []time.Duration
	TotalDuration time.Duration
	Operations    int
	Errors        int
}

type WorkerResult struct {
	Latencies  []time.Duration
	Operations int
	Errors     int
}

func main() {
	config := &BenchConfig{
		ClickHouseURL: "clickhouse://localhost:9000/lookup_experiment",
		NumRows:       1000,
		NumWorkers:    10,
	}

	flag.StringVar(&config.ClickHouseURL, "url", config.ClickHouseURL, "ClickHouse connection URL")
	flag.IntVar(&config.NumRows, "rows", config.NumRows, "Number of random rows to fetch for benchmarking")
	flag.IntVar(&config.NumWorkers, "workers", config.NumWorkers, "Number of concurrent workers")
	flag.Parse()

	fmt.Printf("Starting person event lookup benchmark\n")
	fmt.Printf("Configuration: %d rows, %d workers\n", config.NumRows, config.NumWorkers)

	conn, err := clickhouse.Open(&clickhouse.Options{
		Addr: []string{"localhost:9000"},
		Auth: clickhouse.Auth{
			Database: "lookup_experiment",
			Username: "default",
			Password: "",
		},
		Settings: clickhouse.Settings{
			"max_execution_time": 60,
		},
		DialTimeout:      time.Second * 30,
		MaxOpenConns:     config.NumWorkers + 5,
		MaxIdleConns:     config.NumWorkers + 5,
		ConnMaxLifetime:  time.Hour,
		ConnOpenStrategy: clickhouse.ConnOpenInOrder,
	})
	if err != nil {
		log.Fatal("Failed to connect to ClickHouse:", err)
	}
	defer conn.Close()

	if err := conn.Ping(context.Background()); err != nil {
		log.Fatal("Failed to ping ClickHouse:", err)
	}

	fmt.Println("Connected to ClickHouse successfully")

	// Fetch random rows for benchmarking
	fmt.Printf("Fetching %d random rows from person_performed_events...\n", config.NumRows)
	randomRows, err := fetchRandomRows(conn, config.NumRows)
	if err != nil {
		log.Fatal("Failed to fetch random rows:", err)
	}

	if len(randomRows) == 0 {
		log.Fatal("No rows found in person_performed_events table")
	}

	fmt.Printf("Fetched %d rows, starting benchmark...\n", len(randomRows))

	// Run benchmark
	result := runBenchmark(conn, randomRows, config)

	// Print results
	printResults(result)
}

func fetchRandomRows(conn driver.Conn, numRows int) ([]PersonEvent, error) {
	ctx := context.Background()

	// First get the total count to calculate random offsets
	var totalCount uint64
	err := conn.QueryRow(ctx, "SELECT count(1) FROM person_performed_events").Scan(&totalCount)
	if err != nil {
		return nil, fmt.Errorf("failed to get row count: %w", err)
	}

	if totalCount == 0 {
		return nil, fmt.Errorf("no rows found in person_performed_events")
	}

	// Use TABLESAMPLE to get random rows efficiently
	query := `
		SELECT team_id, person_id, event_name 
		FROM person_performed_events 
		ORDER BY rand()
		LIMIT ?
	`

	rows, err := conn.Query(ctx, query, numRows)
	if err != nil {
		return nil, fmt.Errorf("failed to execute random query: %w", err)
	}
	defer rows.Close()

	var result []PersonEvent
	for rows.Next() {
		var pe PersonEvent
		if err := rows.Scan(&pe.TeamID, &pe.PersonID, &pe.EventName); err != nil {
			return nil, fmt.Errorf("failed to scan row: %w", err)
		}
		result = append(result, pe)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("row iteration error: %w", err)
	}

	return result, nil
}

func runBenchmark(conn driver.Conn, rows []PersonEvent, config *BenchConfig) *BenchResult {
	var wg sync.WaitGroup
	workerResults := make([]*WorkerResult, config.NumWorkers)

	// Split rows among workers
	rowsPerWorker := len(rows) / config.NumWorkers
	startTime := time.Now()

	for i := 0; i < config.NumWorkers; i++ {
		wg.Add(1)

		// Calculate row slice for this worker
		startIdx := i * rowsPerWorker
		endIdx := startIdx + rowsPerWorker
		workerRows := rows[startIdx:endIdx]

		go func(workerID int, workerRows []PersonEvent) {
			defer wg.Done()
			workerResults[workerID] = workerBench(conn, workerRows)
		}(i, workerRows)
	}

	wg.Wait()
	totalDuration := time.Since(startTime)

	// Combine worker results
	result := &BenchResult{
		TotalDuration: totalDuration,
	}

	totalLatencies := 0
	for _, wr := range workerResults {
		if wr != nil {
			result.Operations += wr.Operations
			result.Errors += wr.Errors
			totalLatencies += len(wr.Latencies)
		}
	}

	// Combine all latencies
	result.Latencies = make([]time.Duration, 0, totalLatencies)
	for _, wr := range workerResults {
		if wr != nil {
			result.Latencies = append(result.Latencies, wr.Latencies...)
		}
	}

	return result
}

func workerBench(conn driver.Conn, rows []PersonEvent) *WorkerResult {
	ctx := context.Background()
	query := "SELECT 1 FROM person_performed_events WHERE team_id = ? AND person_id = ? AND event_name = ? LIMIT 1"

	result := &WorkerResult{
		Latencies: make([]time.Duration, 0, len(rows)),
	}

	for _, row := range rows {
		start := time.Now()

		var exists int
		err := conn.QueryRow(ctx, query, row.TeamID, row.PersonID, row.EventName).Scan(&exists)

		latency := time.Since(start)

		result.Latencies = append(result.Latencies, latency)
		result.Operations++
		if err != nil {
			result.Errors++
		}
	}

	return result
}

func printResults(result *BenchResult) {
	if len(result.Latencies) == 0 {
		fmt.Println("No successful operations recorded")
		return
	}

	// Sort latencies for percentile calculations
	sort.Slice(result.Latencies, func(i, j int) bool {
		return result.Latencies[i] < result.Latencies[j]
	})

	// Calculate statistics
	var totalLatency time.Duration
	for _, lat := range result.Latencies {
		totalLatency += lat
	}

	avgLatency := totalLatency / time.Duration(len(result.Latencies))
	minLatency := result.Latencies[0]
	maxLatency := result.Latencies[len(result.Latencies)-1]

	// Calculate percentiles
	p50 := result.Latencies[int(float64(len(result.Latencies))*0.5)]
	p90 := result.Latencies[int(float64(len(result.Latencies))*0.90)]
	p95 := result.Latencies[int(float64(len(result.Latencies))*0.95)]
	p99 := result.Latencies[int(float64(len(result.Latencies))*0.99)]

	throughput := float64(result.Operations) / totalLatency.Seconds() /*result.TotalDuration.Seconds()*/

	fmt.Printf("\n=== Benchmark Results ===\n")
	fmt.Printf("Total Operations: %d\n", result.Operations)
	fmt.Printf("Errors: %d (%.2f%%)\n", result.Errors, float64(result.Errors)/float64(result.Operations)*100)
	fmt.Printf("Total Duration: %v\n", result.TotalDuration)
	fmt.Printf("Throughput: %.2f ops/sec\n", throughput)
	fmt.Printf("\n=== Latency Statistics ===\n")
	fmt.Printf("Average: %v\n", avgLatency)
	fmt.Printf("Minimum: %v\n", minLatency)
	fmt.Printf("Maximum: %v\n", maxLatency)
	fmt.Printf("P50: %v\n", p50)
	fmt.Printf("P90: %v\n", p90)
	fmt.Printf("P95: %v\n", p95)
	fmt.Printf("P99: %v\n", p99)

	// Calculate standard deviation
	var variance float64
	avgNanos := float64(avgLatency.Nanoseconds())
	for _, lat := range result.Latencies {
		diff := float64(lat.Nanoseconds()) - avgNanos
		variance += diff * diff
	}
	variance /= float64(len(result.Latencies))
	stdDev := time.Duration(math.Sqrt(variance))
	fmt.Printf("Std Dev: %v\n", stdDev)
}
