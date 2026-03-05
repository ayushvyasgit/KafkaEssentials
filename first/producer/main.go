package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"time"
	"github.com/segmentio/kafka-go"
)

func createTopic(broker, topic string) {
	for {
		conn, err := kafka.Dial("tcp", broker)
		if err != nil {
			fmt.Println("Waiting for Kafka...")
			time.Sleep(2 * time.Second)
			continue
		}
		defer conn.Close()

		err = conn.CreateTopics(kafka.TopicConfig{
			Topic: topic, NumPartitions: 1, ReplicationFactor: 1,
		})
		if err == nil {
			fmt.Println("✅ Topic created!")
		}
		break
	}
}

func main() {
	broker := os.Getenv("KAFKA_BROKER")
	topic := "my-first-topic"

	createTopic(broker, topic)

	writer := &kafka.Writer{
		Addr:     kafka.TCP(broker),
		Topic:    topic,
		Balancer: &kafka.LeastBytes{},
	}
	defer writer.Close()

	for i := 0; ; i++ {
		msg := fmt.Sprintf("Message #%d at %s", i, time.Now().Format("15:04:05"))
		err := writer.WriteMessages(context.Background(),
			kafka.Message{Value: []byte(msg)},
		)
		if err != nil {
			log.Printf("❌ Send Error: %v", err)
		} else {
			fmt.Printf("📤 Sent: %s\n", msg)
		}
		time.Sleep(3 * time.Second)
	}
}