import ballerina/http;

configurable int healthPort = 51191;

listener http:Listener healthListener = new (healthPort);

service /health on healthListener {

    resource function get .() returns http:Ok {
        return {body: {status: "ready"}};
    }
}
