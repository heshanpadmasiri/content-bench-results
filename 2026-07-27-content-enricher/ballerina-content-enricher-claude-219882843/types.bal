// Incoming message. Open records preserve any additional fields supplied by the
// caller so they can be forwarded unchanged after enrichment.
public type IncomingUser readonly & record {
    string id;
};

public type IncomingMessage readonly & record {
    IncomingUser user;
};

// A row from the `user_addresses` table. Field names match the enriched
// `address` object exactly, so `toJson()` yields the required shape.
type AddressRow record {|
    string street;
    string city;
    string state;
    string postalCode;
    string country;
|};
