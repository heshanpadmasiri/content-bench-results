// Backend origins parsed into their connection parts. Requests are forwarded
// over a raw TCP socket (see forwardRaw) so no hop-by-hop headers are emitted.
final BackendTarget orderTarget = check parseBackend(orderBackend);
final BackendTarget invoiceTarget = check parseBackend(invoiceBackend);
