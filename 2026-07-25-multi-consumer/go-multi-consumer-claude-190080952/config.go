package main

// Kafka + SASL configuration (owned by the benchmark; do not change).
const (
	kafkaBootstrap  = "127.0.0.1:64119"
	saslUsername    = "tokenbench"
	saslPassword    = "tokenbench-secret"
	consumerGroup   = "token-bench-multi-consumer"
	httpListenAddr  = ":64118"
)

// route ties a fulfillmentType to its Kafka topic and PostgreSQL database.
type route struct {
	fulfillmentType string
	topic           string
	dbURL           string
}

var routes = []route{
	{
		fulfillmentType: "shipment",
		topic:           "orders.fulfillment.shipment.v1",
		dbURL:           "postgres://tokenbench:tokenbench@127.0.0.1:64120/shipment_ops?sslmode=disable",
	},
	{
		fulfillmentType: "store_pickup",
		topic:           "orders.fulfillment.pickup.v1",
		dbURL:           "postgres://tokenbench:tokenbench@127.0.0.1:64120/pickup_ops?sslmode=disable",
	},
	{
		fulfillmentType: "digital",
		topic:           "orders.fulfillment.digital.v1",
		dbURL:           "postgres://tokenbench:tokenbench@127.0.0.1:64120/digital_ops?sslmode=disable",
	},
}

// topicByType maps a fulfillmentType to its Kafka topic for HTTP ingestion.
var topicByType = func() map[string]string {
	m := make(map[string]string, len(routes))
	for _, r := range routes {
		m[r.fulfillmentType] = r.topic
	}
	return m
}()
