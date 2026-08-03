package main

import (
	"context"
	"time"

	"github.com/segmentio/kafka-go"
	"github.com/segmentio/kafka-go/sasl/plain"
)

// producer publishes raw event bodies to their routed Kafka topic and waits for
// the broker to acknowledge each write.
type producer struct {
	writer *kafka.Writer
}

func newProducer() *producer {
	mechanism := plain.Mechanism{
		Username: kafkaUsername,
		Password: kafkaPassword,
	}
	w := &kafka.Writer{
		Addr:      kafka.TCP(kafkaBroker),
		Balancer:  &kafka.Hash{},
		Transport: &kafka.Transport{SASL: mechanism},
		// Wait for all in-sync replicas before returning success.
		RequiredAcks: kafka.RequireAll,
		// Synchronous writes: WriteMessages blocks until the broker acks.
		Async:        false,
		WriteTimeout: 10 * time.Second,
	}
	return &producer{writer: w}
}

// publish writes body to topic using key as the record key, blocking until the
// broker acknowledges (or the context/timeout expires).
func (p *producer) publish(ctx context.Context, topic, key string, body []byte) error {
	return p.writer.WriteMessages(ctx, kafka.Message{
		Topic: topic,
		Key:   []byte(key),
		Value: body,
	})
}

func (p *producer) close() error {
	return p.writer.Close()
}
