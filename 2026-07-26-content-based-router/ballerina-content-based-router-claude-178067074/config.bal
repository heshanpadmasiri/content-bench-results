// Fixed port for the router services.
configurable int routerPort = 55944;

// Backend origins. The incoming path and query are appended to these.
configurable string orderBackend = "http://127.0.0.1:55945";
configurable string invoiceBackend = "http://127.0.0.1:55946";
