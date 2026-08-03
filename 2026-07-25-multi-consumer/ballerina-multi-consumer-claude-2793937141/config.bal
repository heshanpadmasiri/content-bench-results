// Fixed benchmark-owned infrastructure settings. These are provided as fixed
// values by the task and must be present for the app to run standalone, so
// they are module constants rather than externally-supplied configurables.

const int servicePort = 58540;

const string kafkaBootstrap = "127.0.0.1:58541";
const string kafkaUsername = "tokenbench";
const string kafkaPassword = "tokenbench-secret";
const string kafkaGroupId = "token-bench-multi-consumer";

const string shipmentTopic = "orders.fulfillment.shipment.v1";
const string pickupTopic = "orders.fulfillment.pickup.v1";
const string digitalTopic = "orders.fulfillment.digital.v1";

const string dbHost = "127.0.0.1";
const int dbPort = 58542;
const string dbUsername = "tokenbench";
const string dbPassword = "tokenbench";
const string shipmentDatabase = "shipment_ops";
const string pickupDatabase = "pickup_ops";
const string digitalDatabase = "digital_ops";

const string typeShipment = "shipment";
const string typeStorePickup = "store_pickup";
const string typeDigital = "digital";
