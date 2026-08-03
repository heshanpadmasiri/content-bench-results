package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"time"
)

var currencyRe = regexp.MustCompile(`^[A-Z]{3}$`)

// validFulfillmentTypes is the closed set accepted by the service.
var validFulfillmentTypes = map[string]bool{
	"shipment":     true,
	"store_pickup": true,
	"digital":      true,
}

// event holds the validated, parsed fields of a fulfillment event. The raw
// JSON is retained so the complete event (including additional properties) can
// be persisted verbatim.
type event struct {
	EventID         string
	OrderID         string
	OccurredAt      time.Time
	CustomerID      string
	FulfillmentType string
	TotalAmount     json.Number
	Currency        string
	Raw             []byte
}

// parseAndValidate parses raw request/record bytes into an event, enforcing the
// documented schema. Additional properties are tolerated (and preserved in Raw).
func parseAndValidate(raw []byte) (*event, error) {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()

	var m map[string]json.RawMessage
	if err := dec.Decode(&m); err != nil {
		return nil, fmt.Errorf("invalid JSON: %w", err)
	}
	// Reject trailing garbage / multiple top-level values.
	if dec.More() {
		return nil, errors.New("unexpected trailing data after JSON object")
	}

	ev := &event{Raw: raw}
	var err error

	if ev.EventID, err = nonEmptyString(m, "eventId"); err != nil {
		return nil, err
	}
	if ev.OrderID, err = nonEmptyString(m, "orderId"); err != nil {
		return nil, err
	}
	if ev.CustomerID, err = nonEmptyString(m, "customerId"); err != nil {
		return nil, err
	}

	occurredRaw, ok := m["occurredAt"]
	if !ok {
		return nil, errors.New("occurredAt is required")
	}
	var occurredStr string
	if err := json.Unmarshal(occurredRaw, &occurredStr); err != nil {
		return nil, errors.New("occurredAt must be a string")
	}
	if ev.OccurredAt, err = time.Parse(time.RFC3339, occurredStr); err != nil {
		return nil, fmt.Errorf("occurredAt must be an RFC 3339 timestamp: %w", err)
	}

	ftRaw, ok := m["fulfillmentType"]
	if !ok {
		return nil, errors.New("fulfillmentType is required")
	}
	if err := json.Unmarshal(ftRaw, &ev.FulfillmentType); err != nil {
		return nil, errors.New("fulfillmentType must be a string")
	}
	if !validFulfillmentTypes[ev.FulfillmentType] {
		return nil, fmt.Errorf("fulfillmentType %q is not allowed", ev.FulfillmentType)
	}

	amtRaw, ok := m["totalAmount"]
	if !ok {
		return nil, errors.New("totalAmount is required")
	}
	dec2 := json.NewDecoder(bytes.NewReader(amtRaw))
	dec2.UseNumber()
	var amtVal interface{}
	if err := dec2.Decode(&amtVal); err != nil {
		return nil, errors.New("totalAmount must be a number")
	}
	num, ok := amtVal.(json.Number)
	if !ok {
		return nil, errors.New("totalAmount must be a JSON number")
	}
	f, err := num.Float64()
	if err != nil {
		return nil, errors.New("totalAmount must be a valid number")
	}
	if f < 0 {
		return nil, errors.New("totalAmount must be >= 0")
	}
	ev.TotalAmount = num

	currRaw, ok := m["currency"]
	if !ok {
		return nil, errors.New("currency is required")
	}
	if err := json.Unmarshal(currRaw, &ev.Currency); err != nil {
		return nil, errors.New("currency must be a string")
	}
	if !currencyRe.MatchString(ev.Currency) {
		return nil, errors.New("currency must be exactly three uppercase ASCII letters")
	}

	return ev, nil
}

func nonEmptyString(m map[string]json.RawMessage, key string) (string, error) {
	raw, ok := m[key]
	if !ok {
		return "", fmt.Errorf("%s is required", key)
	}
	var s string
	if err := json.Unmarshal(raw, &s); err != nil {
		return "", fmt.Errorf("%s must be a string", key)
	}
	if s == "" {
		return "", fmt.Errorf("%s must be a non-empty string", key)
	}
	return s, nil
}
