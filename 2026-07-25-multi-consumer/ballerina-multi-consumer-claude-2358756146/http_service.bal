import ballerina/http;
import ballerina/log;
import ballerinax/kafka;

listener http:Listener orderListener = new (HTTP_PORT);

service / on orderListener {

    // Ready only after Kafka and all three databases respond.
    resource function get health() returns http:Ok|http:ServiceUnavailable {
        error? shipmentPing = pingDatabase(shipmentDb);
        error? pickupPing = pingDatabase(pickupDb);
        error? digitalPing = pingDatabase(digitalDb);
        if shipmentPing is error || pickupPing is error || digitalPing is error {
            return <http:ServiceUnavailable>{body: {message: "databases not ready"}};
        }

        kafka:TopicPartition[]|error partitions = orderProducer->getTopicPartitions(SHIPMENT_TOPIC);
        if partitions is error {
            return <http:ServiceUnavailable>{body: {message: "kafka not ready"}};
        }

        if !consumersReady {
            return <http:ServiceUnavailable>{body: {message: "consumers not ready"}};
        }

        return <http:Ok>{body: {status: "ok"}};
    }

    resource function post orders(http:Request request)
            returns http:Accepted|http:BadRequest|http:ServiceUnavailable {

        byte[]|error rawBytes = request.getBinaryPayload();
        if rawBytes is error {
            return <http:BadRequest>{body: {message: "request body must be a JSON object"}};
        }

        string|error bodyText = string:fromBytes(rawBytes);
        if bodyText is error {
            return <http:BadRequest>{body: {message: "request body must be UTF-8 JSON"}};
        }

        json|error payload = bodyText.fromJsonString();
        if payload is error {
            return <http:BadRequest>{body: {message: "request body must be valid JSON"}};
        }

        OrderEvent|error event = validateEvent(payload);
        if event is error {
            return <http:BadRequest>{body: {message: event.message()}};
        }

        string fulfillmentType = event.fulfillmentType;
        string eventId = event.eventId;
        string topic = selectTopic(fulfillmentType);

        error? published = publishRecord(topic, eventId, rawBytes);
        if published is error {
            log:printError("failed to publish to kafka", eventId = eventId, topic = topic);
            return <http:ServiceUnavailable>{body: {message: "unable to acknowledge event"}};
        }

        AcceptedResponse acceptedBody = {status: "accepted", eventId: eventId};
        return <http:Accepted>{body: acceptedBody};
    }
}
