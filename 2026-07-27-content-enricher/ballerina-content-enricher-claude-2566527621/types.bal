// Row shape returned from the user_addresses table. Field names bind to the
// exact SQL column labels, so snake_case is used deliberately here.
type AddressRow record {|
    string street;
    string city;
    string state;
    string postal_code;
    string country;
|};

// Enriched address block added at the top level of the outgoing message.
type Address record {|
    string street;
    string city;
    string state;
    string postalCode;
    string country;
|};
