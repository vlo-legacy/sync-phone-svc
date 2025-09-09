package database

import (
	"database/sql"
	"fmt"
	"log"
	"strings"
	"time"

	cfg "sync-phone-consumer/config"

	_ "github.com/lib/pq"
)

// PhoneNumber represents a phone number record from the database
type PhoneNumber struct {
	ID             string     `json:"id"`
	CreatedAt      *time.Time `json:"created_at"`
	UpdatedAt      *time.Time `json:"updated_at"`
	Classification int        `json:"classification"`
	Phone          string     `json:"phone"`
	Type           int        `json:"type"`
	UserID         *string    `json:"user_id"`
	Name           *string    `json:"name"`
	CountryCode    *string    `json:"country_code"`
	Business       *bool      `json:"business"`
	Priority       *bool      `json:"priority"`
	Verified       *bool      `json:"verified"`
	SpamScore      *float64   `json:"spam_score"`
}

// PhoneDataInput represents the input data structure from Kafka
type PhoneDataInput struct {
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

// DB holds the database connection
type DB struct {
	*sql.DB
}

// NewConnection creates a new database connection
func NewConnection(host, port, dbname, user, password, sslmode string) (*DB, error) {
	connStr := fmt.Sprintf("host=%s port=%s dbname=%s user=%s password=%s sslmode=%s",
		host, port, dbname, user, password, sslmode)

	db, err := sql.Open("postgres", connStr)
	if err != nil {
		return nil, fmt.Errorf("failed to open database connection: %v", err)
	}

	// Test the connection
	if err := db.Ping(); err != nil {
		return nil, fmt.Errorf("failed to ping database: %v", err)
	}

	return &DB{db}, nil
}

// Close closes the database connection
func (db *DB) Close() error {
	log.Println("🔌 Closing database connection")
	return db.DB.Close()
}

// UpsertPhoneNumber inserts or updates a phone number record using a single SQL statement
func (db *DB) UpsertPhoneNumber(data PhoneDataInput) error {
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

	// First, check if a record with this phone number exists and has a user_id
	var existingUserID *string
	var existingName *string
	checkQuery := `SELECT user_id, name FROM phone_number WHERE phone = $1`
	err = db.QueryRow(checkQuery, data.PhoneNumber).Scan(&existingUserID, &existingName)

	// If record exists and has user_id, insert new name into separate table instead of updating
	if err == nil && existingUserID != nil && existingName != nil && *existingName != data.FullName {
		// Insert new name into names table
		insertNameQuery := `
			INSERT INTO names (id, created_at, updated_at, name, phone, user_id, named_user_id)
			VALUES (gen_random_uuid(), $1, $2, $3, $4, $5, $6)
			ON CONFLICT (user_id, phone, name) DO NOTHING
		`
		_, err = db.Exec(insertNameQuery, time.Now(), time.Now(), data.FullName, data.PhoneNumber, *existingUserID, *existingUserID)
		if err != nil {
			log.Printf("Warning: Failed to insert name into names table: %v", err)
		} else {
			log.Printf("   Skipped name update for user-associated phone %s, inserted into names table: %s", data.PhoneNumber, data.FullName)
		}
	}

	// Use PostgreSQL's INSERT ... ON CONFLICT for efficient upsert
	// Note: user_id is not updated as it's not provided in the input data and should be preserved
	query := `
		INSERT INTO phone_number (
			id, created_at, updated_at, classification, phone, type, 
			name, country_code, business, priority, verified, spam_score
		) VALUES (
			$1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12
		)
		ON CONFLICT (phone) DO UPDATE SET
			updated_at = EXCLUDED.updated_at,
			classification = EXCLUDED.classification,
			type = EXCLUDED.type,
			name = CASE 
				WHEN phone_number.user_id IS NOT NULL THEN phone_number.name 
				ELSE EXCLUDED.name 
			END,
			spam_score = EXCLUDED.spam_score
	`

	_, err = db.Exec(query,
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
		return fmt.Errorf("failed to upsert phone number: %v", err)
	}

	log.Printf("   ID: %s, Name: %s, Type: %s, Classification: %d, Spam Score: %.2f",
		data.ID, data.FullName, data.Type, classification, *spamScore)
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
		return 2 // Default to UNKNOWN for unrecognized types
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
		} else if riskLevel >= 2 {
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
				return cfg.GetCountryCode(prefix)
			}
		}
	}

	return "VN"
}
