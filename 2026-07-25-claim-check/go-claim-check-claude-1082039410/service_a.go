package main

import (
	"context"
	"encoding/json"
	"net/http"
	"time"

	"github.com/redis/go-redis/v9"
)

func registerServiceA(mux *http.ServeMux, rdb *redis.Client) {
	mux.HandleFunc("GET /health", healthHandler(rdb))
	mux.HandleFunc("POST /messages", serviceAMessages(rdb))
}

// nonEmptyString reports whether v is a string with at least one character.
func nonEmptyString(v interface{}) bool {
	s, ok := v.(string)
	return ok && s != ""
}

// validAddress reports whether v is an object containing non-empty string
// street, city, state, postalCode, and country fields.
func validAddress(v interface{}) bool {
	addr, ok := v.(map[string]interface{})
	if !ok {
		return false
	}
	for _, field := range []string{"street", "city", "state", "postalCode", "country"} {
		if !nonEmptyString(addr[field]) {
			return false
		}
	}
	return true
}

func serviceAMessages(rdb *redis.Client) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var payload map[string]interface{}
		dec := json.NewDecoder(r.Body)
		if err := dec.Decode(&payload); err != nil || payload == nil {
			fail(w, http.StatusBadRequest)
			return
		}
		// Reject any trailing content after the JSON object.
		if dec.More() {
			fail(w, http.StatusBadRequest)
			return
		}

		// Reject input that already carries fields this service is meant to add.
		if _, exists := payload["messageId"]; exists {
			fail(w, http.StatusBadRequest)
			return
		}
		if _, exists := payload["deliveryAddress"]; exists {
			fail(w, http.StatusBadRequest)
			return
		}

		if !nonEmptyString(payload["userId"]) {
			fail(w, http.StatusBadRequest)
			return
		}
		if !nonEmptyString(payload["userName"]) {
			fail(w, http.StatusBadRequest)
			return
		}
		if !validAddress(payload["userAddress"]) {
			fail(w, http.StatusBadRequest)
			return
		}

		userID := payload["userId"].(string)

		messageID, err := generateMessageID()
		if err != nil {
			fail(w, http.StatusInternalServerError)
			return
		}

		// Persist only the original userId, keyed by the generated message ID.
		ctx, cancel := context.WithTimeout(r.Context(), downstreamTimeout)
		defer cancel()
		if err := rdb.Set(ctx, "claim:"+messageID, userID, 5*time.Minute).Err(); err != nil {
			fail(w, http.StatusInternalServerError)
			return
		}

		// Strip the user ID, attach the claim's message ID, keep everything else.
		delete(payload, "userId")
		payload["messageId"] = messageID

		body, err := json.Marshal(payload)
		if err != nil {
			fail(w, http.StatusInternalServerError)
			return
		}

		forward(w, intermediaryURL, body)
	}
}
