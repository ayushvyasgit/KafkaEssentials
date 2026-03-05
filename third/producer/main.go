package main

import (
	"context"
	"encoding/json" // New: For JSON bundles
	"fmt"
	"log"
	"os"
	"time"

	"github.com/google/uuid" // You might need: go get github.com/google/uuid
	"github.com/segmentio/kafka-go"
)

// Order represents our "Data Bundle"
type Order struct {
	ID       string `json:"id"`
	User     string `json:"user"`
	Item     string `json:"item"`
	Quantity int    `json:"quantity"`
}

func main() {
	broker := os.Getenv("KAFKA_BROKER")
	topic := "my-first-topic"

	writer := &kafka.Writer{
		Addr:     kafka.TCP(broker),
		Topic:    topic,
		Balancer: &kafka.LeastBytes{},
	}
	defer writer.Close()

	for i := 0; ; i++ {
		// Create a realistic order bundle
		order := Order{
			ID:       uuid.New().String(),
			User:     "Ayush",
			Item:     "Mushroom Pizza",
			Quantity: 2,
		}

		// Turn the bundle into bytes for Kafka
		orderBytes, _ := json.Marshal(order)

		err := writer.WriteMessages(context.Background(),
			kafka.Message{
				Key:   []byte(order.ID),
				Value: orderBytes,
			},
		)

		if err != nil {
			log.Printf("❌ Send Error: %v", err)
		} else {
			fmt.Printf("📤 Sent Order: %s\n", order.ID)
		}
		time.Sleep(3 * time.Second)
	}
}