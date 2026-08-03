import ballerina/http;

const int HEALTH_PORT = 51445;

service /health on new http:Listener(HEALTH_PORT) {

    resource function get .() returns http:Ok {
        return {body: {status: "ready"}};
    }
}
