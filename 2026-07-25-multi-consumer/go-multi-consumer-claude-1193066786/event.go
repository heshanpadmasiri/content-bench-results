package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"time"
)

// event holds the validated, canonical fields of a fulfillment event. The
// complete original document is preserved in Raw so nothing is lost.
type event struct {
	EventID         string
	OrderID         string
	OccurredAt      time.Time
	CustomerID      string
	FulfillmentType string
	TotalAmount     json.Number
	Currency        string
	Raw             json.RawMessage
}

// parseAndValidate parses the raw request/record body and enforces the schema:
//   - eventId, orderId, customerId: non-empty strings
//   - occurredAt: RFC 3339 timestamp
//   - fulfillmentType: exactly one of the known routes
//   - totalAmount: JSON number >= 0
//   - currency: exactly three uppercase ASCII letters
//
// Additional properties are permitted and preserved in Raw. The body must be a
// single JSON object.
func parseAndValidate(raw []byte) (event, error) {
	var ev event

	// Ensure the payload is a JSON object (not array, string, etc.) and decode
	// numbers as json.Number so totalAmount type can be verified exactly.
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var obj map[string]json.RawMessage
	if err := dec.Decode(&obj); err != nil {
		return ev, fmt.Errorf("body is not a JSON object: %w", err)
	}
	if dec.More() {
		return ev, fmt.Errorf("body has trailing content after JSON object")
	}

	eventID, err := requireNonEmptyString(obj, "eventId")
	if err != nil {
		return ev, err
	}
	orderID, err := requireNonEmptyString(obj, "orderId")
	if err != nil {
		return ev, err
	}
	customerID, err := requireNonEmptyString(obj, "customerId")
	if err != nil {
		return ev, err
	}

	occurredAtStr, err := requireString(obj, "occurredAt")
	if err != nil {
		return ev, err
	}
	occurredAt, err := time.Parse(time.RFC3339, occurredAtStr)
	if err != nil {
		return ev, fmt.Errorf("occurredAt is not an RFC 3339 timestamp: %w", err)
	}

	fulfillmentType, err := requireString(obj, "fulfillmentType")
	if err != nil {
		return ev, err
	}
	if _, ok := routeByFulfillmentType(fulfillmentType); !ok {
		return ev, fmt.Errorf("fulfillmentType %q is not a known route", fulfillmentType)
	}

	totalAmount, err := requireNonNegativeNumber(obj, "totalAmount")
	if err != nil {
		return ev, err
	}

	currency, err := requireString(obj, "currency")
	if err != nil {
		return ev, err
	}
	if !isThreeUpperAlpha(currency) {
		return ev, fmt.Errorf("currency must be exactly three uppercase ASCII letters")
	}

	ev = event{
		EventID:         eventID,
		OrderID:         orderID,
		OccurredAt:      occurredAt,
		CustomerID:      customerID,
		FulfillmentType: fulfillmentType,
		TotalAmount:     totalAmount,
		Currency:        currency,
		Raw:             append(json.RawMessage(nil), raw...),
	}
	return ev, nil
}

func requireString(obj map[string]json.RawMessage, key string) (string, error) {
	rawVal, ok := obj[key]
	if !ok {
		return "", fmt.Errorf("%s is required", key)
	}
	var s string
	if err := json.Unmarshal(rawVal, &s); err != nil {
		return "", fmt.Errorf("%s must be a string", key)
	}
	return s, nil
}

func requireNonEmptyString(obj map[string]json.RawMessage, key string) (string, error) {
	s, err := requireString(obj, key)
	if err != nil {
		return "", err
	}
	if s == "" {
		return "", fmt.Errorf("%s must be a non-empty string", key)
	}
	return s, nil
}

func requireNonNegativeNumber(obj map[string]json.RawMessage, key string) (json.Number, error) {
	rawVal, ok := obj[key]
	if !ok {
		return "", fmt.Errorf("%s is required", key)
	}
	// json.Number unmarshals only from JSON numbers, not strings/bools.
	var n json.Number
	if err := json.Unmarshal(rawVal, &n); err != nil {
		return "", fmt.Errorf("%s must be a JSON number", key)
	}
	f, err := n.Float64()
	if err != nil {
		return "", fmt.Errorf("%s must be a JSON number", key)
	}
	if f < 0 {
		return "", fmt.Errorf("%s must be >= 0", key)
	}
	return n, nil
}

func isThreeUpperAlpha(s string) bool {
	if len(s) != 3 {
		return false
	}
	for i := 0; i < 3; i++ {
		c := s[i]
		if c < 'A' || c > 'Z' {
			return false
		}
	}
	return true
}
