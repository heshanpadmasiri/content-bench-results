package main

import (
	"context"
	"encoding/json"
	"net/http"

	"github.com/redis/go-redis/v9"
)

func registerServiceB(mux *http.ServeMux, rdb *redis.Client) {
	mux.HandleFunc("GET /health", healthHandler(rdb))
	mux.HandleFunc("POST /messages", serviceBMessages(rdb))
}

func serviceBMessages(rdb *redis.Client) http.HandlerFunc {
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

		// The user ID must not already be present; Service B restores it.
		if _, exists := payload["userId"]; exists {
			fail(w, http.StatusBadRequest)
			return
		}
		if !nonEmptyString(payload["messageId"]) {
			fail(w, http.StatusBadRequest)
			return
		}

		messageID := payload["messageId"].(string)
		claimKey := "claim:" + messageID

		ctx, cancel := context.WithTimeout(r.Context(), downstreamTimeout)
		defer cancel()

		userID, err := rdb.Get(ctx, claimKey).Result()
		if err == redis.Nil {
			fail(w, http.StatusNotFound)
			return
		}
		if err != nil {
			fail(w, http.StatusInternalServerError)
			return
		}

		// Swap the claim's message ID back out for the original user ID,
		// preserving all other fields.
		delete(payload, "messageId")
		payload["userId"] = userID

		body, err := json.Marshal(payload)
		if err != nil {
			fail(w, http.StatusInternalServerError)
			return
		}

		// Only drop the claim once the delivery has been accepted downstream,
		// so a failed delivery can be retried.
		if forward(w, finalURL, body) {
			rdb.Del(ctx, claimKey)
		}
	}
}
