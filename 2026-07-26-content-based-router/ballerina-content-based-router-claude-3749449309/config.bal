// Fixed listener port for the router.
configurable int routerPort = 54520;

// Backend origins. The incoming path and query are appended to these.
configurable string ordersBackend = "http://127.0.0.1:54521";
configurable string invoicesBackend = "http://127.0.0.1:54522";
