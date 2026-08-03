// Database connection settings.
configurable string dbHost = "127.0.0.1";
configurable int dbPort = 59713;
configurable string dbName = "tokenbench";
configurable string dbUser = "tokenbench";
configurable string dbPassword = "tokenbench";

// Downstream delivery endpoint (base URL; the message is POSTed to /enriched-messages).
configurable string downstreamBaseUrl = "http://127.0.0.1:59714";

// HTTP service port.
configurable int servicePort = 59712;
