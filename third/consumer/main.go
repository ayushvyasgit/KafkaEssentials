package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/signal" // Listen for the "Stop" signal
	"syscall"   // System-level signals

	"github.com/segmentio/kafka-go"
)

type Order struct {
	ID       string `json:"id"`
	User     string `json:"user"`
	Item     string `json:"item"`
	Quantity int    `json:"quantity"`
}

func main() {
	broker := os.Getenv("KAFKA_BROKER")
	topic := "my-first-topic"

	// 1. Setup Reader
	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers: []string{broker},
		Topic:   topic,
		GroupID: "order-tracker-group", // Same Group ID for all replicas
	})

	// 2. Setup the "Stop Listener"
	// This uses 'os/signal' and 'syscall' so the error goes away
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)

	fmt.Println("📥 Consumer is awake and waiting for orders...")

	// 3. The Infinite Loop (Processing Events)
	go func() {
		for {
			m, err := reader.ReadMessage(context.Background())
			if err != nil {
				return // Stop reading if there's a big error
			}

			var order Order
			if err := json.Unmarshal(m.Value, &order); err == nil {
				fmt.Printf("✨ Received: %dx %s for %s [Offset: %d]\n", 
					order.Quantity, order.Item, order.User, m.Offset)
			}
		}
	}()

	// 4. Graceful Shutdown
	<-sigChan // This blocks until you stop Docker or hit Ctrl+C
	fmt.Println("\n🛑 Stopping consumer safely...")
	reader.Close() // Clean up connection
}