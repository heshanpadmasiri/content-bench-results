// Fixed listener port for the content-based router.
configurable int routerPort = 63566;

// Backend origins (host + port). The incoming path and query are appended when
// forwarding. Requests are forwarded over a raw socket so the exact set of
// wire headers is controlled by this application, not the HTTP client transport.
configurable string ordersHost = "127.0.0.1";
configurable int ordersPort = 63567;
configurable string invoicesHost = "127.0.0.1";
configurable int invoicesPort = 63568;
