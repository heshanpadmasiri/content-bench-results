package main

// Kafka / SASL connection settings owned by the benchmark.
const (
	kafkaBootstrap = "127.0.0.1:64391"
	kafkaUsername  = "tokenbench"
	kafkaPassword  = "tokenbench-secret"
	kafkaGroupID   = "token-bench-multi-consumer"

	httpAddr = ":64390"
)

// route describes where a given fulfillmentType is published and consumed.
type route struct {
	fulfillmentType string
	topic           string
	dbURL           string
}

// routes enumerates the three supported fulfillment types. The map key is the
// top-level fulfillmentType value from the incoming event.
var routes = map[string]route{
	"shipment": {
		fulfillmentType: "shipment",
		topic:           "orders.fulfillment.shipment.v1",
		dbURL:           "postgres://tokenbench:tokenbench@127.0.0.1:64392/shipment_ops?sslmode=disable",
	},
	"store_pickup": {
		fulfillmentType: "store_pickup",
		topic:           "orders.fulfillment.pickup.v1",
		dbURL:           "postgres://tokenbench:tokenbench@127.0.0.1:64392/pickup_ops?sslmode=disable",
	},
	"digital": {
		fulfillmentType: "digital",
		topic:           "orders.fulfillment.digital.v1",
		dbURL:           "postgres://tokenbench:tokenbench@127.0.0.1:64392/digital_ops?sslmode=disable",
	},
}
