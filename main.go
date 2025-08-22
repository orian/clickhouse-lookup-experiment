package main

import (
	"context"
	"crypto/rand"
	"flag"
	"fmt"
	"log"
	"math/big"
	rand2 "math/rand"
	"sync"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	"github.com/google/uuid"
)

type Config struct {
	ClickHouseURL           string
	PersonEventsTarget      int64
	BehaviouralEventsTarget int64
	BatchSize               int
	Workers                 int
	TeamIDRange             int
	EventNames              []string
	FilterHashes            []string
}

type Stats struct {
	mu                        sync.Mutex
	PersonEventsInserted      int64
	BehaviouralEventsInserted int64
	StartTime                 time.Time
}

func (s *Stats) AddPersonEvents(count int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.PersonEventsInserted += count
}

func (s *Stats) AddBehaviouralEvents(count int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.BehaviouralEventsInserted += count
}

func (s *Stats) Print() {
	s.mu.Lock()
	defer s.mu.Unlock()
	elapsed := time.Since(s.StartTime)
	personRate := float64(s.PersonEventsInserted) / elapsed.Seconds()
	behaviouralRate := float64(s.BehaviouralEventsInserted) / elapsed.Seconds()

	fmt.Printf("\rProgress: Person Events: %d (%.0f/sec) | Behavioural Events: %d (%.0f/sec) | Elapsed: %v",
		s.PersonEventsInserted, personRate,
		s.BehaviouralEventsInserted, behaviouralRate,
		elapsed.Truncate(time.Second))
}

func main() {
	config := &Config{
		ClickHouseURL:           "clickhouse://localhost:9000/lookup_experiment",
		PersonEventsTarget:      400_000_000,   // 400M
		BehaviouralEventsTarget: 2_000_000_000, // 2B
		BatchSize:               50000,
		Workers:                 8,
		TeamIDRange:             200000,
		EventNames: []string{
			"page_view", "click", "signup", "login", "purchase", "add_to_cart",
			"checkout_started", "payment_completed", "user_registered", "session_start",
			"session_end", "search", "download", "share", "like", "comment",
		},
		FilterHashes: []string{
			"filter_001", "filter_002", "filter_003", "filter_004", "filter_005",
			"filter_006", "filter_007", "filter_008", "filter_009", "filter_010",
			"filter_011", "filter_012", "filter_013", "filter_014", "filter_015",
			"filter_016", "filter_017", "filter_018", "filter_019", "filter_020",
		},
	}

	flag.StringVar(&config.ClickHouseURL, "url", config.ClickHouseURL, "ClickHouse connection URL")
	flag.Int64Var(&config.PersonEventsTarget, "person-events", config.PersonEventsTarget, "Number of person events to insert")
	flag.Int64Var(&config.BehaviouralEventsTarget, "behavioural-events", config.BehaviouralEventsTarget, "Number of behavioural events to insert")
	flag.IntVar(&config.BatchSize, "batch-size", config.BatchSize, "Batch size for inserts")
	flag.IntVar(&config.Workers, "workers", config.Workers, "Number of worker goroutines")
	flag.Parse()

	stats := &Stats{StartTime: time.Now()}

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
		MaxOpenConns:     5,
		MaxIdleConns:     5,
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
	fmt.Printf("Targets: Person Events: %d, Behavioural Events: %d\n",
		config.PersonEventsTarget, config.BehaviouralEventsTarget)
	fmt.Printf("Workers: %d, Batch Size: %d\n", config.Workers, config.BatchSize)

	var wg sync.WaitGroup

	// Start progress reporter
	go func() {
		ticker := time.NewTicker(5 * time.Second)
		defer ticker.Stop()
		for range ticker.C {
			stats.Print()
		}
	}()

	// Insert person_performed_events
	fmt.Println("\nInserting person_performed_events...")
	wg.Add(config.Workers)
	for i := 0; i < config.Workers; i++ {
		go func(workerID int) {
			defer wg.Done()
			insertPersonEventsNative(conn, config, stats, workerID)
		}(i)
	}
	wg.Wait()

	// Insert behavioural_filter_matched_events
	fmt.Println("\nInserting behavioural_filter_matched_events...")
	wg.Add(config.Workers)
	for i := 0; i < config.Workers; i++ {
		go func(workerID int) {
			defer wg.Done()
			insertBehaviouralEventsNative(conn, config, stats, workerID)
		}(i)
	}
	wg.Wait()

	stats.Print()
	fmt.Println("\nData insertion completed!")

	elapsed := time.Since(stats.StartTime)
	totalRecords := stats.PersonEventsInserted + stats.BehaviouralEventsInserted
	fmt.Printf("Total records inserted: %d in %v (%.0f records/sec)\n",
		totalRecords, elapsed.Truncate(time.Second), float64(totalRecords)/elapsed.Seconds())
}

func insertPersonEventsNative(conn driver.Conn, config *Config, stats *Stats, workerID int) {
	batchesPerWorker := config.PersonEventsTarget / int64(config.Workers) / int64(config.BatchSize)

	type teamPerson struct {
		team   int32
		person uuid.UUID
	}
	teamPersons := make([]teamPerson, 0, 100000)

	for batch := int64(0); batch < batchesPerWorker; batch++ {
		ctx := context.Background()

		batch, err := conn.PrepareBatch(ctx, "INSERT INTO person_performed_events (team_id, person_id, event_name)")
		if err != nil {
			log.Printf("Worker %d: Failed to prepare batch: %v", workerID, err)
			continue
		}

		for i := 0; i < config.BatchSize; i++ {

			var tp teamPerson
			if rand2.Float32() < 0.3 {
				tp = teamPersons[rand2.Intn(len(teamPersons))]
			} else {
				tp = teamPerson{
					team:   int32(randomInt(config.TeamIDRange)),
					person: uuid.New(),
				}
				teamPersons = append(teamPersons, tp)
			}

			eventName := config.EventNames[randomInt(len(config.EventNames))]

			err := batch.Append(tp.team, tp.person, eventName)
			if err != nil {
				log.Printf("Worker %d: Failed to append to batch: %v", workerID, err)
				break
			}
		}

		if err := batch.Send(); err != nil {
			log.Printf("Worker %d: Failed to send batch: %v", workerID, err)
		} else {
			stats.AddPersonEvents(int64(config.BatchSize))
		}
	}
}

func insertBehaviouralEventsNative(conn driver.Conn, config *Config, stats *Stats, workerID int) {
	batchesPerWorker := config.BehaviouralEventsTarget / int64(config.Workers) / int64(config.BatchSize)

	for batch := int64(0); batch < batchesPerWorker; batch++ {
		ctx := context.Background()

		batch, err := conn.PrepareBatch(ctx, "INSERT INTO behavioural_filter_matched_events (team_id, person_id, date, filter_hash, counter)")
		if err != nil {
			log.Printf("Worker %d: Failed to prepare batch: %v", workerID, err)
			continue
		}

		for i := 0; i < config.BatchSize; i++ {
			teamID := int32(randomInt(config.TeamIDRange))
			personID := uuid.New()
			filterHash := config.FilterHashes[randomInt(len(config.FilterHashes))]
			date := randomDate()
			counter := int32(randomInt(100) + 1)

			err := batch.Append(teamID, personID, date, filterHash, counter)
			if err != nil {
				log.Printf("Worker %d: Failed to append to batch: %v", workerID, err)
				break
			}
		}

		if err := batch.Send(); err != nil {
			log.Printf("Worker %d: Failed to send batch: %v", workerID, err)
		} else {
			stats.AddBehaviouralEvents(int64(config.BatchSize))
		}
	}
}

func randomInt(max int) int {
	n, _ := rand.Int(rand.Reader, big.NewInt(int64(max)))
	return int(n.Int64())
}

func randomDate() time.Time {
	// Generate dates in the last 365 days
	days := randomInt(365)
	return time.Now().AddDate(0, 0, -days).Truncate(24 * time.Hour)
}
