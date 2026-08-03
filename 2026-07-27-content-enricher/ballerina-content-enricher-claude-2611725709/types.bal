type UserInfo record {
    string id;
};

type Message record {
    UserInfo user;
};

type AddressRow record {|
    string street;
    string city;
    string state;
    string postalCode;
    string country;
|};
