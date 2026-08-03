package main

// Fixed infrastructure configuration for the benchmark. These values are owned
// by the benchmark harness; this service only connects to them.

const (
	httpAddr = ":64681"

	kafkaBroker   = "127.0.0.1:64682"
	kafkaUsername = "tokenbench"
	kafkaPassword = "tokenbench-secret"
	consumerGroup = "token-bench-multi-consumer"
)

// route ties a fulfillmentType to its Kafka topic and PostgreSQL database.
type route struct {
	fulfillmentType string
	topic           string
	postgresURL     string
}

// routes is the fixed routing table. Order is irrelevant.
var routes = []route{
	{
		fulfillmentType: "shipment",
		topic:           "orders.fulfillment.shipment.v1",
		postgresURL:     "postgres://tokenbench:tokenbench@127.0.0.1:64683/shipment_ops?sslmode=disable",
	},
	{
		fulfillmentType: "store_pickup",
		topic:           "orders.fulfillment.pickup.v1",
		postgresURL:     "postgres://tokenbench:tokenbench@127.0.0.1:64683/pickup_ops?sslmode=disable",
	},
	{
		fulfillmentType: "digital",
		topic:           "orders.fulfillment.digital.v1",
		postgresURL:     "postgres://tokenbench:tokenbench@127.0.0.1:64683/digital_ops?sslmode=disable",
	},
}

// routeByFulfillmentType returns the route for a fulfillmentType, or false.
func routeByFulfillmentType(ft string) (route, bool) {
	for _, r := range routes {
		if r.fulfillmentType == ft {
			return r, true
		}
	}
	return route{}, false
}
