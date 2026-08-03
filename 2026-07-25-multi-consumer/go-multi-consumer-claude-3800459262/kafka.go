package main

import (
	"context"
	"crypto/tls"
	"fmt"
	"time"

	"github.com/segmentio/kafka-go"
	"github.com/segmentio/kafka-go/sasl"
	"github.com/segmentio/kafka-go/sasl/plain"
)

// saslMechanism builds the SASL/PLAIN mechanism shared by the producer and the
// consumers.
func saslMechanism() sasl.Mechanism {
	return plain.Mechanism{
		Username: kafkaUsername,
		Password: kafkaPassword,
	}
}

// newDialer returns a kafka Dialer configured for SASL_PLAINTEXT (SASL over a
// plaintext transport, i.e. no TLS).
func newDialer() *kafka.Dialer {
	return &kafka.Dialer{
		Timeout:       10 * time.Second,
		DualStack:     true,
		SASLMechanism: saslMechanism(),
		TLS:           nil, // SASL_PLAINTEXT: authentication without TLS
	}
}

// newTransport returns a kafka Transport for the producer / admin client using
// SASL over plaintext.
func newTransport() *kafka.Transport {
	return &kafka.Transport{
		SASL: saslMechanism(),
		TLS:  (*tls.Config)(nil),
	}
}

// newWriter creates a producer that waits for full acknowledgement before
// WriteMessages returns. The topic is set per-message.
func newWriter(transport *kafka.Transport) *kafka.Writer {
	return &kafka.Writer{
		Addr:         kafka.TCP(kafkaBootstrap),
		Balancer:     &kafka.Hash{},
		RequiredAcks: kafka.RequireAll,
		Async:        false,
		Transport:    transport,
	}
}

// checkKafka verifies broker connectivity (and SASL auth) by requesting cluster
// metadata.
func checkKafka(ctx context.Context, transport *kafka.Transport) error {
	client := &kafka.Client{
		Addr:      kafka.TCP(kafkaBootstrap),
		Timeout:   10 * time.Second,
		Transport: transport,
	}
	if _, err := client.Metadata(ctx, &kafka.MetadataRequest{}); err != nil {
		return fmt.Errorf("kafka metadata: %w", err)
	}
	return nil
}
