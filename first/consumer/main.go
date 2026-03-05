package main

import (
	"context"
	"fmt"
	"time"
	"os"
	"github.com/segmentio/kafka-go"
)

func main() {
	broker := os.Getenv("KAFKA_BROKER")
	topic := "my-first-topic"

	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:     []string{broker},
		Topic:       topic,
		GroupID:     "my-group",
		StartOffset: kafka.FirstOffset,
	})
	defer reader.Close()

	fmt.Println("📥 Consumer waiting for messages...")

	for {
    m, err := reader.ReadMessage(context.Background())
    if err != nil {
        break
    }

    fmt.Printf("📥 Received: %s\n", string(m.Value))

    // SIMULATE HARD WORK: Imagine saving this to a database
    fmt.Println("⚙️  Processing message... (taking 2 seconds)")
    time.Sleep(2 * time.Second) 

    fmt.Printf("✅ Finished processing Offset: %d\n", m.Offset)
}
}