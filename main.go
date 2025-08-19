package main

import (
	"flag"
	"log"
	"sync-phone-consumer/api"
	"sync-phone-consumer/worker"
)

func main() {

	flag.Parse()

	worker.InitConfig()

	// Initialize database connection
	if err := worker.InitDatabase(); err != nil {
		log.Printf("❌ Failed to initialize database connection: %v", err)
		log.Println("❌ Cannot start Kafka consumer without database. Exiting...")
		return
	}

	monitor := api.NewServiceMonitor()

	// Set the global service monitor reference in worker package
	worker.ServiceMonitor = monitor

	go func() {
		if err := monitor.Start(); err != nil {
			log.Printf("❌ Service monitor error: %v", err)
		}
	}()

	go func() {
		if err := worker.StartKafkaConsumer(); err != nil {
			log.Printf("❌ Kafka consumer error: %v", err)
		}
	}()

	// Keep the main process running
	log.Println("🔄 Kafka consumer and health monitor are running.")

	select {}
}
