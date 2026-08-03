// Service configuration
configurable int servicePort = 59222;

// PostgreSQL connection configuration
configurable string dbHost = "127.0.0.1";
configurable int dbPort = 59223;
configurable string dbName = "tokenbench";
configurable string dbUser = "tokenbench";
configurable string dbPassword = "tokenbench";

// Downstream endpoint configuration
configurable string downstreamUrl = "http://127.0.0.1:59224";
configurable string downstreamPath = "/enriched-messages";
