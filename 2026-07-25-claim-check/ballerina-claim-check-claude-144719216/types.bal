// Open records so any additional fields (nested or top-level) are preserved
// through cloneWithType(). The wire keys are used verbatim.

type UserAddress record {
    string street;
    string city;
    string state;
    string postalCode;
    string country;
};

// Inbound shape accepted by Service A.
type IncomingMessage record {
    string userId;
    string userName;
    UserAddress userAddress;
};

// Inbound shape accepted by Service B.
type ClaimedMessage record {
    string messageId;
};
