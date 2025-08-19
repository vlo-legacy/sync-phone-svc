package worker

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"strings"
	"sync"
	"sync-phone-consumer/config"
	"sync-phone-consumer/database"
	"time"

	"github.com/IBM/sarama"
)

// Global config instance
var cfg *config.Config
var db *database.DB

// Global service monitor reference (will be set by main package)
var ServiceMonitor interface {
	RecordMessage()
	RecordBatchProcessed(count int)
}

// BatchProcessor handles batch processing of phone number records
type BatchProcessor struct {
	batchSize    int
	batchTimeout time.Duration
	batch        []database.PhoneDataInput
	mutex        sync.Mutex
	ticker       *time.Ticker
	done         chan bool
	timerActive  bool // Track if timer is currently running
}

// KafkaMessage represents the structure of incoming Kafka messages
type KafkaMessage struct {
	Operation string    `json:"operation"`
	Data      PhoneData `json:"data"`
	Source    string    `json:"source"`
	Timestamp string    `json:"timestamp"`
}

// PhoneData represents the phone data structure
type PhoneData struct {
	ID          string `json:"id"`
	PhoneNumber string `json:"phone_number"`
	FullName    string `json:"full_name"`
	Type        string `json:"type"`
	Category    string `json:"category"`
	RiskLevel   int    `json:"risk_level"`
	Source      string `json:"source"`
	CreatedAt   string `json:"created_at"`
	ProcessedAt string `json:"processed_at"`
}

// KafkaConsumer represents a Kafka consumer
type KafkaConsumer struct {
	consumer       sarama.ConsumerGroup
	topic          string
	ready          chan bool
	batchProcessor *BatchProcessor
}

// NewBatchProcessor creates a new batch processor
func NewBatchProcessor(batchSize int, batchTimeout time.Duration) *BatchProcessor {
	return &BatchProcessor{
		batchSize:    batchSize,
		batchTimeout: batchTimeout,
		batch:        make([]database.PhoneDataInput, 0, batchSize),
		ticker:       time.NewTicker(batchTimeout),
		done:         make(chan bool),
		timerActive:  false,
	}
}

// startTimer starts the timer if it's not already running
func (bp *BatchProcessor) startTimer() {
	bp.mutex.Lock()
	defer bp.mutex.Unlock()

	if !bp.timerActive && len(bp.batch) > 0 {
		bp.timerActive = true
		log.Printf("⏰ Starting timer for batch processing (every %v)", bp.batchTimeout)
	}
}

// stopTimer stops the timer if there are no records
func (bp *BatchProcessor) stopTimer() {
	bp.mutex.Lock()
	defer bp.mutex.Unlock()

	if bp.timerActive && len(bp.batch) == 0 {
		bp.timerActive = false
		log.Printf("⏰ Stopping timer (no records in batch)")
	}
}

// Start starts the batch processor
func (bp *BatchProcessor) Start() {
	log.Printf("🚀 Starting batch processor: %d records OR every %v (whichever comes first)", bp.batchSize, bp.batchTimeout)

	go func() {
		for {
			select {
			case <-bp.ticker.C:
				// Only process if timer is active and there are records
				bp.mutex.Lock()
				currentSize := len(bp.batch)
				timerActive := bp.timerActive
				bp.mutex.Unlock()

				if timerActive && currentSize > 0 {
					log.Printf("⏰ Timer triggered! Processing %d records (every %v)", currentSize, bp.batchTimeout)
					bp.processBatch()
				}
				// If timer is not active, just continue (no processing)
			case <-bp.done:
				bp.ticker.Stop()
				log.Printf("🛑 Batch processor stopping, processing remaining records...")
				// Process any remaining items
				bp.processBatch()
				return
			}
		}
	}()
}

// GetBatchStatus returns the current batch status
func (bp *BatchProcessor) GetBatchStatus() (currentSize, targetSize int) {
	bp.mutex.Lock()
	defer bp.mutex.Unlock()
	return len(bp.batch), bp.batchSize
}

// GetTimerStatus returns the current timer status
func (bp *BatchProcessor) GetTimerStatus() bool {
	bp.mutex.Lock()
	defer bp.mutex.Unlock()
	return bp.timerActive
}

// Stop stops the batch processor
func (bp *BatchProcessor) Stop() {
	close(bp.done)
}

// AddToBatch adds a phone data record to the current batch
func (bp *BatchProcessor) AddToBatch(data database.PhoneDataInput) {
	bp.mutex.Lock()
	defer bp.mutex.Unlock()

	bp.batch = append(bp.batch, data)
	currentSize := len(bp.batch)

	// Start timer if this is the first record
	if currentSize == 1 {
		bp.startTimer()
	}

	// If batch reaches 500 records, process immediately (don't wait for timer)
	if currentSize >= bp.batchSize {
		log.Printf("📦 Batch reached %d records! Processing immediately (after %v)", currentSize, bp.batchTimeout)
		go bp.processBatch()
	} else {
		// Log progress every 100 records
		if currentSize%100 == 0 {
			log.Printf("📦 Batch accumulation: %d/%d records", currentSize, bp.batchSize)
		}
	}

	// Note: Records will also be processed every 10s by timer if not reaching 500
}

// processBatch processes the current batch of records
func (bp *BatchProcessor) processBatch() {
	bp.mutex.Lock()
	if len(bp.batch) == 0 {
		bp.mutex.Unlock()
		return
	}

	// Copy current batch and clear it
	currentBatch := make([]database.PhoneDataInput, len(bp.batch))
	copy(currentBatch, bp.batch)
	batchSize := len(bp.batch)
	bp.batch = bp.batch[:0]
	bp.mutex.Unlock()

	if len(currentBatch) == 0 {
		return
	}

	// Stop timer since batch is now empty
	bp.stopTimer()

	// Determine if this was triggered by size or timer
	triggerType := "timer"
	if batchSize >= bp.batchSize {
		triggerType = "size limit"
	}

	log.Printf("🔄 Processing batch of %d records (triggered by %s)...", batchSize, triggerType)

	// Process batch in database
	if err := processBatchInDatabase(currentBatch); err != nil {
		log.Printf("❌ Batch processing failed: %v", err)
		// Could implement retry logic here
	} else {
		// Record batch processing for monitoring
		if ServiceMonitor != nil {
			ServiceMonitor.RecordBatchProcessed(len(currentBatch))
		}

		if triggerType == "size limit" {
			log.Printf("✅ Successfully processed %d records immediately (size limit reached)", batchSize)
		} else {
			log.Printf("✅ Successfully processed %d records (timer-based, every %v)", batchSize, bp.batchTimeout)
		}
	}
}

// processBatchInDatabase processes a batch of records in the database
func processBatchInDatabase(batch []database.PhoneDataInput) error {
	if db == nil {
		return fmt.Errorf("database connection not initialized")
	}

	// Use a transaction for batch processing
	tx, err := db.Begin()
	if err != nil {
		return fmt.Errorf("failed to begin transaction: %v", err)
	}
	defer tx.Rollback() // Will be ignored if tx.Commit() succeeds

	// Prepare the upsert statement
	query := `
		INSERT INTO phone_number (
			id, created_at, updated_at, classification, phone, type, 
			name, country_code, business, priority, verified, spam_score
		) VALUES (
			$1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12
		)
		ON CONFLICT (phone) DO UPDATE SET
			id = EXCLUDED.id,
			updated_at = EXCLUDED.updated_at,
			classification = EXCLUDED.classification,
			type = EXCLUDED.type,
			name = EXCLUDED.name,
			country_code = EXCLUDED.country_code,
			business = EXCLUDED.business,
			priority = EXCLUDED.priority,
			verified = EXCLUDED.verified,
			spam_score = EXCLUDED.spam_score
	`

	stmt, err := tx.Prepare(query)
	if err != nil {
		return fmt.Errorf("failed to prepare statement: %v", err)
	}
	defer stmt.Close()

	// Process each record in the batch
	for _, data := range batch {
		// Parse timestamps
		createdAt, err := time.Parse(time.RFC3339, data.CreatedAt)
		if err != nil {
			log.Printf("Warning: Failed to parse created_at timestamp: %v", err)
			createdAt = time.Now()
		}

		// Map phone type from string to integer
		phoneType := mapPhoneTypeToInt(data.Type)

		// Map category/risk level to classification
		classification := mapRiskLevelToClassification(data.RiskLevel, data.Category, data.Type)

		// Extract country code from phone number
		countryCode := extractCountryCode(data.PhoneNumber)

		// Calculate spam score based on risk level (0.0 to 1.0)
		var spamScore *float64
		if data.RiskLevel > 0 {
			score := calculateSpamScore(data.RiskLevel)
			spamScore = &score
		}

		_, err = stmt.Exec(
			data.ID,
			createdAt,
			time.Now(),
			classification,
			data.PhoneNumber,
			phoneType,
			data.FullName,
			countryCode,
			false, // business
			false, // priority
			false, // verified
			spamScore,
		)
		if err != nil {
			return fmt.Errorf("failed to execute statement for %s: %v", data.PhoneNumber, err)
		}
	}

	// Commit the transaction
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("failed to commit transaction: %v", err)
	}

	return nil
}

// IsDatabaseReady checks if the database connection is available
func IsDatabaseReady() bool {
	return db != nil
}

// InitConfig initializes the configuration
func InitConfig() {
	cfg = config.Load()
}

// InitDatabase initializes the database connection
func InitDatabase() error {
	var err error

	// Try to establish database connection
	db, err = database.NewConnection(
		cfg.DBHost,
		cfg.DBPort,
		cfg.DBName,
		cfg.DBUser,
		cfg.DBPassword,
		cfg.DBSSLMode,
	)

	if err != nil {
		return fmt.Errorf("failed to initialize database connection: %v", err)
	}

	// Test the connection
	if err := db.Ping(); err != nil {
		return fmt.Errorf("database connection test failed: %v", err)
	}

	log.Println("✅ Database connection established and tested successfully")
	return nil
}

// NewKafkaConsumer creates a new Kafka consumer
func NewKafkaConsumer() (*KafkaConsumer, error) {
	// Check if database connection is available
	if db == nil {
		return nil, fmt.Errorf("database connection not initialized - call InitDatabase() first")
	}

	// Create batch processor with 500 rows per 10 seconds
	batchProcessor := NewBatchProcessor(cfg.BatchSize, time.Duration(cfg.BatchTimeout)*time.Second)
	batchProcessor.Start()

	config := sarama.NewConfig()
	config.Consumer.Group.Rebalance.Strategy = sarama.BalanceStrategyRoundRobin
	config.Consumer.Offsets.Initial = sarama.OffsetOldest

	consumer, err := sarama.NewConsumerGroup([]string{cfg.KafkaBrokers}, cfg.KafkaGroupID, config)
	if err != nil {
		batchProcessor.Stop()
		return nil, fmt.Errorf("failed to create consumer group: %v", err)
	}

	return &KafkaConsumer{
		consumer:       consumer,
		topic:          cfg.KafkaTopic,
		ready:          make(chan bool),
		batchProcessor: batchProcessor,
	}, nil
}

// StartKafkaConsumer starts consuming messages from Kafka
func StartKafkaConsumer() error {
	// Check if database connection is available
	if db == nil {
		return fmt.Errorf("cannot start Kafka consumer: database connection not initialized")
	}

	consumer, err := NewKafkaConsumer()
	if err != nil {
		return fmt.Errorf("failed to create Kafka consumer: %v", err)
	}
	defer func() {
		consumer.consumer.Close()
		consumer.batchProcessor.Stop()
	}()

	ctx := context.Background()
	for {
		err := consumer.consumer.Consume(ctx, []string{consumer.topic}, consumer)
		if err != nil {
			log.Printf("Error from consumer: %v", err)
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		consumer.ready = make(chan bool)
	}
}

// Setup is called when a new session is created
func (k *KafkaConsumer) Setup(sarama.ConsumerGroupSession) error {
	close(k.ready)
	return nil
}

// Cleanup is called when a session is finished
func (k *KafkaConsumer) Cleanup(sarama.ConsumerGroupSession) error {
	return nil
}

// ConsumeClaim processes messages from a claim
func (k *KafkaConsumer) ConsumeClaim(session sarama.ConsumerGroupSession, claim sarama.ConsumerGroupClaim) error {
	for {
		select {
		case message := <-claim.Messages():
			if err := k.processMessage(message); err != nil {
				log.Printf("Error processing message: %v", err)
			}
			session.MarkMessage(message, "")
		case <-session.Context().Done():
			return nil
		}
	}
}

// processMessage processes a single Kafka message
func (k *KafkaConsumer) processMessage(message *sarama.ConsumerMessage) error {
	var kafkaMsg KafkaMessage
	if err := json.Unmarshal(message.Value, &kafkaMsg); err != nil {
		return fmt.Errorf("failed to unmarshal message: %v", err)
	}

	// Record message for monitoring
	if ServiceMonitor != nil {
		ServiceMonitor.RecordMessage()
	}

	// Convert PhoneData to PhoneDataInput for batch processing
	phoneDataInput := database.PhoneDataInput{
		ID:          kafkaMsg.Data.ID,
		PhoneNumber: kafkaMsg.Data.PhoneNumber,
		FullName:    kafkaMsg.Data.FullName,
		Type:        kafkaMsg.Data.Type,
		Category:    kafkaMsg.Data.Category,
		RiskLevel:   kafkaMsg.Data.RiskLevel,
		Source:      kafkaMsg.Data.Source,
		CreatedAt:   kafkaMsg.Data.CreatedAt,
		ProcessedAt: kafkaMsg.Data.ProcessedAt,
	}

	// Add to batch instead of processing immediately
	k.batchProcessor.AddToBatch(phoneDataInput)

	log.Printf("📥 Added to batch: %s (Name: %s)", kafkaMsg.Data.PhoneNumber, kafkaMsg.Data.FullName)
	return nil
}

// handleCreateOperation handles the create operation
func (k *KafkaConsumer) handleCreateOperation(data PhoneData) error {
	// Check if database connection is available
	if db == nil {
		return fmt.Errorf("database connection not initialized")
	}

	// Convert PhoneData to PhoneDataInput for database operations
	phoneDataInput := database.PhoneDataInput{
		ID:          data.ID,
		PhoneNumber: data.PhoneNumber,
		FullName:    data.FullName,
		Type:        data.Type,
		Category:    data.Category,
		RiskLevel:   data.RiskLevel,
		Source:      data.Source,
		CreatedAt:   data.CreatedAt,
		ProcessedAt: data.ProcessedAt,
	}

	// Upsert the phone number to database
	if err := db.UpsertPhoneNumber(phoneDataInput); err != nil {
		log.Printf("❌ Failed to upsert phone number %s: %v", data.PhoneNumber, err)
		return fmt.Errorf("database operation failed: %v", err)
	}

	log.Printf("✅ Successfully processed phone number: %s (Name: %s)", data.PhoneNumber, data.FullName)
	return nil
}

// mapPhoneTypeToInt maps phone type string to integer
// Maps Kafka input types to database type values:
// PERSONAL(0): spam, fraud, harassment, scam (personal/individual threats)
// BUSINESS(1): ads (commercial/business related)
// UNKNOWN(2): unknown, default for unrecognized types
// HOTLINES(3): not used in current input types
func mapPhoneTypeToInt(phoneType string) int {
	switch phoneType {
	case "spam":
		return 0 // PERSONAL
	case "fraud":
		return 0 // PERSONAL
	case "ads":
		return 1 // BUSINESS
	case "harassment":
		return 0 // PERSONAL
	case "scam":
		return 0 // PERSONAL
	case "unknown":
		return 2 // UNKNOWN
	default:
		return 2 // Default to UNKNOWN
	}
}

// mapRiskLevelToClassification maps risk level and category to classification
// Classification values: 0=UNKNOWN, 1=NORMAL, 2=WARNING, 3=ADVERTISING, 4=SPAM, 5=SCAM, 6=ROBOCALL
func mapRiskLevelToClassification(riskLevel int, category string, phoneType string) int {
	// First, check if we can determine classification from category
	switch category {
	case "Quấy rối cá nhân":
		return 4 // SPAM
	case "Quảng cáo":
		return 3 // ADVERTISING
	case "Lừa đảo":
		return 5 // SCAM
	case "Gọi tự động":
		return 6 // ROBOCALL
	}

	// If category doesn't match, use phone type + risk level combination
	switch phoneType {
	case "spam":
		if riskLevel >= 4 {
			return 4 // SPAM
		} else {
			return 2 // WARNING
		}
	case "fraud":
		if riskLevel >= 3 {
			return 5 // SCAM
		} else {
			return 2 // WARNING
		}
	case "ads":
		if riskLevel >= 3 {
			return 3 // ADVERTISING
		} else {
			return 1 // NORMAL
		}
	case "harassment":
		if riskLevel >= 4 {
			return 4 // SPAM
		} else {
			return 2 // WARNING
		}
	case "scam":
		if riskLevel >= 2 {
			return 5 // SCAM
		} else {
			return 2 // WARNING
		}
	case "unknown":
		if riskLevel >= 4 {
			return 4 // SPAM
		} else if riskLevel >= 1 {
			return 2 // WARNING
		} else {
			return 0 // UNKNOWN
		}
	default:
		if riskLevel >= 4 {
			return 4 // SPAM
		} else if riskLevel >= 1 {
			return 2 // WARNING
		} else {
			return 0 // UNKNOWN
		}
	}
}

// calculateSpamScore calculates spam score from risk level (1-5) to score (0.2-1.0)
func calculateSpamScore(riskLevel int) float64 {
	// Map risk level 1-5 to score 0.2-1.0 with direct mapping
	if riskLevel < 1 {
		return 0.2 // Minimum score for very low risk
	}
	if riskLevel > 5 {
		return 1.0 // Maximum score for very high risk
	}

	// Direct mapping: 1→0.2, 2→0.4, 3→0.6, 4→0.8, 5→1.0
	return float64(riskLevel) * 0.2
}

// extractCountryCode extracts country code from phone number
func extractCountryCode(phoneNumber string) string {
	// Normalize
	phoneNumber = strings.TrimSpace(phoneNumber)

	if len(phoneNumber) > 1 && phoneNumber[0] == '+' {
		// Try longest possible match (3 → 2 → 1 digits)
		for length := 3; length >= 1; length-- {
			if len(phoneNumber) > length {
				prefix := phoneNumber[1 : 1+length]
				return config.GetCountryCode(prefix)
			}
		}
	}

	return "VN"
}
