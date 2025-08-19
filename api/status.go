package api

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"sync"
	cfg "sync-phone-consumer/config"
	"time"
)

// ServiceStatus represents the current status of the service
type ServiceStatus struct {
	Status          string      `json:"status"`
	Uptime          string      `json:"uptime"`
	StartTime       time.Time   `json:"start_time"`
	DatabaseStatus  string      `json:"database_status"`
	KafkaStatus     string      `json:"kafka_status"`
	BatchStatus     BatchStatus `json:"batch_status"`
	MessageCount    int64       `json:"message_count"`
	LastMessageTime *time.Time  `json:"last_message_time"`
}

// BatchStatus represents the current batch processing status
type BatchStatus struct {
	CurrentSize    int        `json:"current_size"`
	TargetSize     int        `json:"target_size"`
	TimerActive    bool       `json:"timer_active"`
	BatchTimeout   string     `json:"batch_timeout"`
	TotalProcessed int64      `json:"total_processed"`
	LastBatchTime  *time.Time `json:"last_batch_time"`
}

// ServiceMonitor handles service monitoring and health checks
type ServiceMonitor struct {
	startTime       time.Time
	messageCount    int64
	lastMessageTime *time.Time
	lastBatchTime   *time.Time
	totalProcessed  int64
	mutex           sync.RWMutex
	server          *http.Server
	port            string
}

// NewServiceMonitor creates a new service monitor
func NewServiceMonitor() *ServiceMonitor {
	port := cfg.Load().ServicePort

	return &ServiceMonitor{
		startTime: time.Now(),
		port:      port,
		server: &http.Server{
			Addr: ":" + port,
		},
	}
}

// Start starts the HTTP server for health checks
func (sm *ServiceMonitor) Start() error {
	// Setup routes
	http.HandleFunc("/v1/health", sm.healthHandler)
	http.HandleFunc("/v1/status", sm.statusHandler)
	http.HandleFunc("/v1/metrics", sm.metricsHandler)

	log.Printf("🏥 Starting health check server on port %s", sm.server.Addr)
	log.Printf("🏥 Health check endpoints:")
	log.Printf("   - http://localhost:%s/v1/health", sm.port)
	log.Printf("   - http://localhost:%s/v1/status", sm.port)
	log.Printf("   - http://localhost:%s/v1/metrics", sm.port)

	return sm.server.ListenAndServe()
}

// Stop stops the HTTP server
func (sm *ServiceMonitor) Stop() error {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return sm.server.Shutdown(ctx)
}

// RecordMessage records a message being processed
func (sm *ServiceMonitor) RecordMessage() {
	sm.mutex.Lock()
	defer sm.mutex.Unlock()

	sm.messageCount++
	now := time.Now()
	sm.lastMessageTime = &now
}

// RecordBatchProcessed records a batch being processed
func (sm *ServiceMonitor) RecordBatchProcessed(count int) {
	sm.mutex.Lock()
	defer sm.mutex.Unlock()

	sm.totalProcessed += int64(count)
	now := time.Now()
	sm.lastBatchTime = &now
}

// UpdateDatabaseStatus updates the database status
func (sm *ServiceMonitor) UpdateDatabaseStatus(status string) {
	sm.mutex.Lock()
	defer sm.mutex.Unlock()
	// This will be used by the worker to update database status
}

// UpdateKafkaStatus updates the Kafka status
func (sm *ServiceMonitor) UpdateKafkaStatus(status string) {
	sm.mutex.Lock()
	defer sm.mutex.Unlock()
	// This will be used by the worker to update Kafka status
}

// UpdateBatchStatus updates the batch processing status
func (sm *ServiceMonitor) UpdateBatchStatus(currentSize, targetSize int, timerActive bool, batchTimeout string) {
	sm.mutex.Lock()
	defer sm.mutex.Unlock()
	// This will be used by the worker to update batch status
}

// GetStatus returns the current service status
func (sm *ServiceMonitor) GetStatus() ServiceStatus {
	sm.mutex.RLock()
	defer sm.mutex.RUnlock()

	uptime := time.Since(sm.startTime)

	// Get database status (placeholder - will be updated by worker)
	dbStatus := "unknown"

	// Get Kafka status (placeholder - will be updated by worker)
	kafkaStatus := "unknown"

	// Get batch status (placeholder - will be updated by worker)
	batchStatus := BatchStatus{
		CurrentSize:    0,
		TargetSize:     0,
		TimerActive:    false,
		BatchTimeout:   "0s",
		TotalProcessed: sm.totalProcessed,
		LastBatchTime:  sm.lastBatchTime,
	}

	return ServiceStatus{
		Status:          "running",
		Uptime:          uptime.String(),
		StartTime:       sm.startTime,
		DatabaseStatus:  dbStatus,
		KafkaStatus:     kafkaStatus,
		BatchStatus:     batchStatus,
		MessageCount:    sm.messageCount,
		LastMessageTime: sm.lastMessageTime,
	}
}

// HTTP handlers
func (sm *ServiceMonitor) healthHandler(w http.ResponseWriter, r *http.Request) {
	status := sm.GetStatus()

	if status.DatabaseStatus == "healthy" && status.KafkaStatus == "running" {
		w.WriteHeader(http.StatusOK)
		w.Write([]byte("OK"))
	} else {
		w.WriteHeader(http.StatusServiceUnavailable)
		w.Write([]byte("Service Unavailable"))
	}
}

func (sm *ServiceMonitor) statusHandler(w http.ResponseWriter, r *http.Request) {
	status := sm.GetStatus()

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(status)
}

func (sm *ServiceMonitor) metricsHandler(w http.ResponseWriter, r *http.Request) {
	status := sm.GetStatus()

	// Prometheus-style metrics
	metrics := fmt.Sprintf(`# HELP phone_consumer_messages_total Total messages received
# TYPE phone_consumer_messages_total counter
phone_consumer_messages_total %d

# HELP phone_consumer_batches_total Total batches processed
# TYPE phone_consumer_batches_total counter
phone_consumer_batches_total %d

# HELP phone_consumer_uptime_seconds Service uptime in seconds
# TYPE phone_consumer_uptime_seconds gauge
phone_consumer_uptime_seconds %.2f

# HELP phone_consumer_batch_size_current Current batch size
# TYPE phone_consumer_batch_size_current gauge
phone_consumer_batch_size_current %d

# HELP phone_consumer_timer_active Timer active status
# TYPE phone_consumer_timer_active gauge
phone_consumer_timer_active %d
`,
		status.MessageCount,
		status.BatchStatus.TotalProcessed,
		time.Since(status.StartTime).Seconds(),
		status.BatchStatus.CurrentSize,
		func() int {
			if status.BatchStatus.TimerActive {
				return 1
			} else {
				return 0
			}
		}(),
	)

	w.Header().Set("Content-Type", "text/plain")
	w.Write([]byte(metrics))
}
