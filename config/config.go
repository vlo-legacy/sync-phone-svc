package config

import (
	"log"
	"os"
	"strconv"

	"github.com/joho/godotenv"
)

// CountryCodeMap maps numeric country codes to ISO country codes
var CountryCodeMap = map[string]string{
	"1":   "US", // USA, Canada, etc.
	"44":  "GB", // United Kingdom
	"81":  "JP", // Japan
	"82":  "KR", // South Korea
	"84":  "VN", // Vietnam
	"86":  "CN", // China
	"91":  "IN", // India
	"33":  "FR", // France
	"49":  "DE", // Germany
	"7":   "RU", // Russia / Kazakhstan
	"61":  "AU", // Australia
	"62":  "ID", // Indonesia
	"60":  "MY", // Malaysia
	"63":  "PH", // Philippines
	"65":  "SG", // Singapore
	"66":  "TH", // Thailand
	"92":  "PK", // Pakistan
	"93":  "AF", // Afghanistan
	"94":  "LK", // Sri Lanka
	"95":  "MM", // Myanmar
	"960": "MV", // Maldives
	"961": "LB", // Lebanon (West Asia)
	"962": "JO", // Jordan
	"963": "SY", // Syria
	"964": "IQ", // Iraq
	"965": "KW", // Kuwait
	"966": "SA", // Saudi Arabia
	"971": "AE", // United Arab Emirates
	"972": "IL", // Israel
	"973": "BH", // Bahrain
	"974": "QA", // Qatar
	"975": "BT", // Bhutan
	"976": "MN", // Mongolia
	"977": "NP", // Nepal
}

// GetCountryCode returns the ISO country code for a given numeric country code
func GetCountryCode(numericCode string) string {
	if code, ok := CountryCodeMap[numericCode]; ok {
		return code
	}
	return "VN" // Default to Vietnam
}

// AddCountryCode adds a new country code mapping
func AddCountryCode(numericCode, isoCode string) {
	CountryCodeMap[numericCode] = isoCode
}

// RemoveCountryCode removes a country code mapping
func RemoveCountryCode(numericCode string) {
	delete(CountryCodeMap, numericCode)
}

// Config holds all configuration values
type Config struct {
	ServicePort string

	// PostgreSQL Database Configuration
	DBHost     string
	DBPort     string
	DBName     string
	DBUser     string
	DBPassword string
	DBSSLMode  string

	// Kafka Configuration
	KafkaBrokers string
	KafkaTopic   string
	KafkaGroupID string

	// Batch Processing Configuration
	BatchSize    int
	BatchTimeout int // in seconds
}

// Load loads configuration from .env file and environment variables
func Load() *Config {
	// Load .env file if it exists
	if err := godotenv.Load(); err != nil {
		log.Printf("Warning: .env file not found, using environment variables: %v", err)
	}

	config := &Config{
		ServicePort: getEnv("SERVICE_PORT", "8080"),
		// PostgreSQL Database Configuration
		DBHost:     getEnv("DB_HOST", "localhost"),
		DBPort:     getEnv("DB_PORT", "5432"),
		DBName:     getEnv("DB_NAME", "phone_scheduler"),
		DBUser:     getEnv("DB_USER", "postgres"),
		DBPassword: getEnv("DB_PASSWORD", "password"),
		DBSSLMode:  getEnv("DB_SSL_MODE", "disable"),

		// Kafka Configuration
		KafkaBrokers: getEnv("KAFKA_BROKERS", "localhost:9092"),
		KafkaTopic:   getEnv("KAFKA_TOPIC", "phone-scheduler-events"),
		KafkaGroupID: getEnv("KAFKA_GROUP_ID", "phone-scheduler-group"),

		// Batch Processing Configuration
		BatchSize:    getEnvAsInt("BATCH_SIZE", 500),
		BatchTimeout: getEnvAsInt("BATCH_TIMEOUT", 10), // 10 seconds
	}

	log.Printf("Configuration loaded successfully.")
	return config
}

// getEnv gets an environment variable or returns a default value
func getEnv(key, defaultValue string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return defaultValue
}

// getEnvAsInt gets an environment variable as int or returns a default value
func getEnvAsInt(key string, defaultValue int) int {
	if value := os.Getenv(key); value != "" {
		if intValue, err := strconv.Atoi(value); err == nil {
			return intValue
		}
		log.Printf("Warning: Invalid integer value for %s, using default: %d", key, defaultValue)
	}
	return defaultValue
}

// getEnvAsFloat gets an environment variable as float64 or returns a default value
func getEnvAsFloat(key string, defaultValue float64) float64 {
	if value := os.Getenv(key); value != "" {
		if floatValue, err := strconv.ParseFloat(value, 64); err == nil {
			return floatValue
		}
		log.Printf("Warning: Invalid float value for %s, using default: %f", key, defaultValue)
	}
	return defaultValue
}
