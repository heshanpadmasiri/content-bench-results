// Incoming user object. Open record so that any extra fields (name,
// dateOfBirth, ...) are preserved when the message is re-serialized.
type User record {
    string id;
};

// Incoming message. Open record so that arbitrary top-level fields are
// preserved through enrichment. The runtime validates that a `user` object
// with a string `id` is present, rejecting malformed input with 400.
type Message record {
    User user;
};

// Row shape looked up from the `user_addresses` table. Field names match the
// database column names.
type AddressRow record {|
    string street;
    string city;
    string state;
    string postal_code;
    string country;
|};
