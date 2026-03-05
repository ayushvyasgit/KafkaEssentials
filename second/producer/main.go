package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"time"

	"github.com/google/uuid"
	"github.com/segmentio/kafka-go"
)

type Order struct {
	ID       string `json:"id"`
	User     string `json:"user"`
	Item     string `json:"item"`
	Quantity int    `json:"quantity"`
}

// 🛡️ Gatekeeper: Ensure Kafka is awake before we start
func waitForKafka(broker string) {
	for {
		conn, err := kafka.Dial("tcp", broker)
		if err == nil {
			conn.Close()
			fmt.Println("✅ Kafka broker connected")
			return
		}
		log.Println("⏳ Waiting for Kafka broker...")
		time.Sleep(2 * time.Second)
	}
}

// 🏗️ Architect: Set up the 4-lane highway (Partitions)
func ensureTopicExists(broker, topic string) {
	conn, err := kafka.Dial("tcp", broker)
	if err != nil {
		log.Fatalf("❌ Could not connect to Kafka: %v", err)
	}
	defer conn.Close()

	topicConfig := kafka.TopicConfig{
		Topic:             topic,
		NumPartitions:     4, // Matches your 4 consumer replicas
		ReplicationFactor: 1, //
	}

	err = conn.CreateTopics(topicConfig)
	if err != nil {
		log.Printf("Topic check: %v (likely already exists)", err)
	} else {
		fmt.Println("✅ Topic ready with 4 partitions")
	}
}

func main() {
	broker := os.Getenv("KAFKA_BROKER")
	if broker == "" {
		broker = "localhost:9092" //
	}
	topic := "my-first-topic"

	waitForKafka(broker)
	ensureTopicExists(broker, topic)

	// 📤 The Mailman: Configured for high reliability
	writer := &kafka.Writer{
		Addr:         kafka.TCP(broker),
		Topic:        topic,
		Balancer:     &kafka.Hash{},     // Ensures same Order IDs stay in order
		RequiredAcks: kafka.RequireAll, // Wait for all brokers to confirm
		Async:        false,            // Synchronous sending for the demo
	}

	// 🧹 Flush: Ensure all messages are sent before closing
	defer func() {
		fmt.Println("🧹 Flushing and closing writer...")
		writer.Close()
	}()

	fmt.Println("🚀 Producer started. Press Ctrl+C to stop.")

	for {
		order := Order{
			ID:       uuid.New().String(),
			User:     "Ayush",
			Item:     "Mushroom Pizza",
			Quantity: 2,
		}

		orderBytes, err := json.Marshal(order)
		if err != nil {
			log.Printf("❌ JSON error: %v", err)
			continue
		}

		msg := kafka.Message{
			Key:   []byte(order.ID), // Key used for hashing to partitions
			Value: orderBytes,
		}

		// ⚡ The Send-Off
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		err = writer.WriteMessages(ctx, msg)
		cancel()

		if err != nil {
			log.Printf("❌ Kafka delivery failed: %v", err)
		} else {
			// Delivery Report
			fmt.Printf("📤 Sent Order: %s | Item: %s\n", order.ID, order.Item)
		}

		time.Sleep(2 * time.Second)
	}
}