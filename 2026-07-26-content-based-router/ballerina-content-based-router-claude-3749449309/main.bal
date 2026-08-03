// Backend origins parsed into [host, port]. Forwarding is done over raw TCP
// (see functions.bal) so the router has full control over which headers reach
// the backend — in particular, no Connection/hop-by-hop header is emitted.
final [string, int] & readonly ordersOrigin = check parseOrigin(ordersBackend);
final [string, int] & readonly invoicesOrigin = check parseOrigin(invoicesBackend);
