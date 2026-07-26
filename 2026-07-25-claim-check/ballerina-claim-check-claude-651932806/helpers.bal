import ballerina/http;

function badRequest() returns http:Response {
    http:Response response = new;
    response.statusCode = 400;
    return response;
}

function serverError() returns http:Response {
    http:Response response = new;
    response.statusCode = 500;
    return response;
}

function notFound() returns http:Response {
    http:Response response = new;
    response.statusCode = 404;
    return response;
}

function accepted() returns http:Response {
    http:Response response = new;
    response.statusCode = 202;
    return response;
}

function badGateway() returns http:Response {
    http:Response response = new;
    response.statusCode = 502;
    return response;
}

function isNonEmpty(string value) returns boolean {
    return value.trim().length() > 0;
}

function isValidAddress(UserAddress address) returns boolean {
    string street = address.street;
    string city = address.city;
    string state = address.state;
    string postalCode = address.postalCode;
    string country = address.country;
    return isNonEmpty(value = street) && isNonEmpty(value = city) && isNonEmpty(value = state)
        && isNonEmpty(value = postalCode) && isNonEmpty(value = country);
}
