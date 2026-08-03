package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"time"
)

// fulfillmentEvent is the validated view of an incoming order event. The raw
// request body is preserved verbatim so it can be republished / stored exactly.
type fulfillmentEvent struct {
	EventID         string
	OrderID         string
	OccurredAt      time.Time
	CustomerID      string
	FulfillmentType string
	TotalAmount     json.Number
	Currency        string
	Raw             []byte
}

// validateEvent parses and validates a raw JSON event body. It enforces the
// schema described in the task and returns a fulfillmentEvent on success. The
// original bytes are retained unchanged in Raw.
func validateEvent(raw []byte) (*fulfillmentEvent, error) {
	// The body must be a single JSON object.
	var fields map[string]json.RawMessage
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	if err := dec.Decode(&fields); err != nil {
		return nil, fmt.Errorf("body is not a JSON object: %w", err)
	}
	if dec.More() {
		return nil, errors.New("body contains trailing data after JSON object")
	}

	ev := &fulfillmentEvent{Raw: append([]byte(nil), raw...)}

	var err error
	if ev.EventID, err = requireNonEmptyString(fields, "eventId"); err != nil {
		return nil, err
	}
	if ev.OrderID, err = requireNonEmptyString(fields, "orderId"); err != nil {
		return nil, err
	}
	if ev.CustomerID, err = requireNonEmptyString(fields, "customerId"); err != nil {
		return nil, err
	}

	occurredRaw, ok := fields["occurredAt"]
	if !ok {
		return nil, errors.New("missing field: occurredAt")
	}
	var occurredStr string
	if err := json.Unmarshal(occurredRaw, &occurredStr); err != nil {
		return nil, errors.New("occurredAt must be a string")
	}
	if ev.OccurredAt, err = time.Parse(time.RFC3339, occurredStr); err != nil {
		return nil, fmt.Errorf("occurredAt must be an RFC 3339 timestamp: %w", err)
	}

	ftRaw, ok := fields["fulfillmentType"]
	if !ok {
		return nil, errors.New("missing field: fulfillmentType")
	}
	if err := json.Unmarshal(ftRaw, &ev.FulfillmentType); err != nil {
		return nil, errors.New("fulfillmentType must be a string")
	}
	if _, valid := routes[ev.FulfillmentType]; !valid {
		return nil, fmt.Errorf("fulfillmentType must be one of shipment, store_pickup, digital; got %q", ev.FulfillmentType)
	}

	amountRaw, ok := fields["totalAmount"]
	if !ok {
		return nil, errors.New("missing field: totalAmount")
	}
	var amountNum json.Number
	adec := json.NewDecoder(bytes.NewReader(amountRaw))
	adec.UseNumber()
	if err := adec.Decode(&amountNum); err != nil {
		return nil, errors.New("totalAmount must be a JSON number")
	}
	amountFloat, err := amountNum.Float64()
	if err != nil {
		return nil, errors.New("totalAmount must be a JSON number")
	}
	if amountFloat < 0 {
		return nil, errors.New("totalAmount must be greater than or equal to zero")
	}
	ev.TotalAmount = amountNum

	currencyRaw, ok := fields["currency"]
	if !ok {
		return nil, errors.New("missing field: currency")
	}
	if err := json.Unmarshal(currencyRaw, &ev.Currency); err != nil {
		return nil, errors.New("currency must be a string")
	}
	if !isThreeUpperASCII(ev.Currency) {
		return nil, errors.New("currency must be exactly three uppercase ASCII letters")
	}

	return ev, nil
}

func requireNonEmptyString(fields map[string]json.RawMessage, name string) (string, error) {
	raw, ok := fields[name]
	if !ok {
		return "", fmt.Errorf("missing field: %s", name)
	}
	var s string
	if err := json.Unmarshal(raw, &s); err != nil {
		return "", fmt.Errorf("%s must be a string", name)
	}
	if s == "" {
		return "", fmt.Errorf("%s must be a non-empty string", name)
	}
	return s, nil
}

func isThreeUpperASCII(s string) bool {
	if len(s) != 3 {
		return false
	}
	for i := 0; i < 3; i++ {
		if s[i] < 'A' || s[i] > 'Z' {
			return false
		}
	}
	return true
}
