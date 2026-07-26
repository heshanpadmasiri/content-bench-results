import ballerina/constraint;

// ---- Service A input ----

// Open record: additional fields (at any level) are captured as rest fields
// and preserved when the payload is re-serialized.
public type Address record {
    @constraint:String {minLength: 1}
    string street;
    @constraint:String {minLength: 1}
    string city;
    @constraint:String {minLength: 1}
    string state;
    @constraint:String {minLength: 1}
    string postalCode;
    @constraint:String {minLength: 1}
    string country;
};

public type UserMessage record {
    @constraint:String {minLength: 1}
    string userId;
    @constraint:String {minLength: 1}
    string userName;
    Address userAddress;
};

// ---- Service B input ----

// Only messageId is structurally required; every other field (userName,
// userAddress, deliveryAddress, and any extras) is preserved as a rest field.
public type ClaimedMessage record {
    @constraint:String {minLength: 1}
    string messageId;
};
