import ballerina/http;

configurable int healthPort = 50840;

listener http:Listener healthListener = new (healthPort);

service /health on healthListener {

    resource function get .() returns http:Ok {
        return http:OK;
    }
}
