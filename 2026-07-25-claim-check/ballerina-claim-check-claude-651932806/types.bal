// Open records tolerate and preserve additional inbound fields.

type UserAddress record {
    string street;
    string city;
    string state;
    string postalCode;
    string country;
};

type ServiceAInput record {
    string userId;
    string userName;
    UserAddress userAddress;
};

type ServiceBInput record {
    string messageId;
};
