// External configuration values. Supplied via Config.toml at runtime.

configurable int httpPort = ?;

configurable string kafkaBootstrap = ?;
configurable string kafkaUsername = ?;
configurable string kafkaPassword = ?;
configurable string kafkaConsumerGroup = ?;

configurable string shipmentTopic = ?;
configurable string pickupTopic = ?;
configurable string digitalTopic = ?;

configurable string dbHost = ?;
configurable int dbPort = ?;
configurable string dbUser = ?;
configurable string dbPassword = ?;
configurable string shipmentDbName = ?;
configurable string pickupDbName = ?;
configurable string digitalDbName = ?;
