// Address block shared by both services. Open so any extra address fields
// carried by the caller are preserved end to end.
type Address record {|
    string street;
    string city;
    string state;
    string postalCode;
    string country;
    anydata...;
|};

// Structured view of Service A's inbound payload, used only for validation.
// Open so unknown top-level fields survive the round trip.
type ServiceAInput record {|
    string userId;
    string userName;
    Address userAddress;
    anydata...;
|};

// Generic mutable message used to add/remove top-level keys while preserving
// every other field and value exactly as received.
type Message record {|
    anydata...;
|};
