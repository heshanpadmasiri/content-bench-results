package main

import (
	"bytes"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"io"
	"log"
	"net/http"
	"time"
)

const (
	serviceAPort = "52341"
	serviceBPort = "52342"

	redisAddr = "127.0.0.1:52343"
	redisDB   = 0

	claimTTLSeconds = 300 // five minutes

	intermediaryURL = "http://127.0.0.1:52344/claimed-messages"
	finalURL        = "http://127.0.0.1:52345/deliveries"
)

var httpClient = &http.Client{Timeout: 10 * time.Second}

func main() {
	rdb := newRedisClient(redisAddr, redisDB)

	muxA := http.NewServeMux()
	muxA.HandleFunc("/health", healthHandler)
	muxA.HandleFunc("/messages", serviceAMessages(rdb))

	muxB := http.NewServeMux()
	muxB.HandleFunc("/health", healthHandler)
	muxB.HandleFunc("/messages", serviceBMessages(rdb))

	errCh := make(chan error, 2)

	go func() {
		log.Printf("Service A listening on :%s", serviceAPort)
		errCh <- http.ListenAndServe("127.0.0.1:"+serviceAPort, muxA)
	}()
	go func() {
		log.Printf("Service B listening on :%s", serviceBPort)
		errCh <- http.ListenAndServe("127.0.0.1:"+serviceBPort, muxB)
	}()

	// Block forever; exit if either listener fails.
	log.Fatal(<-errCh)
}

func healthHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	w.WriteHeader(http.StatusOK)
	w.Write([]byte("ok"))
}

// generateMessageID returns a unique, opaque, non-empty message ID that is not
// derived from any user field.
func generateMessageID() (string, error) {
	b := make([]byte, 16)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	return "message-" + hex.EncodeToString(b), nil
}

func nonEmptyString(v interface{}) (string, bool) {
	s, ok := v.(string)
	if !ok || s == "" {
		return "", false
	}
	return s, true
}

// validAddress checks that v is an object with non-empty string values for all
// required address fields.
func validAddress(v interface{}) bool {
	m, ok := v.(map[string]interface{})
	if !ok {
		return false
	}
	for _, field := range []string{"street", "city", "state", "postalCode", "country"} {
		if _, ok := nonEmptyString(m[field]); !ok {
			return false
		}
	}
	return true
}

// serviceAMessages implements the claim-check producer.
func serviceAMessages(rdb *redisClient) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}

		body, err := io.ReadAll(r.Body)
		if err != nil {
			http.Error(w, "cannot read body", http.StatusBadRequest)
			return
		}

		var payload map[string]interface{}
		if err := json.Unmarshal(body, &payload); err != nil {
			http.Error(w, "invalid JSON", http.StatusBadRequest)
			return
		}

		// Reject input that already carries reserved top-level fields.
		if _, present := payload["messageId"]; present {
			http.Error(w, "messageId not allowed in input", http.StatusBadRequest)
			return
		}
		if _, present := payload["deliveryAddress"]; present {
			http.Error(w, "deliveryAddress not allowed in input", http.StatusBadRequest)
			return
		}

		userID, ok := nonEmptyString(payload["userId"])
		if !ok {
			http.Error(w, "userId is required", http.StatusBadRequest)
			return
		}
		if _, ok := nonEmptyString(payload["userName"]); !ok {
			http.Error(w, "userName is required", http.StatusBadRequest)
			return
		}
		if _, present := payload["userAddress"]; !present || !validAddress(payload["userAddress"]) {
			http.Error(w, "valid userAddress is required", http.StatusBadRequest)
			return
		}

		messageID, err := generateMessageID()
		if err != nil {
			http.Error(w, "internal error", http.StatusInternalServerError)
			return
		}

		// Store only the userId in Redis under the claim key with a TTL.
		if err := rdb.setEX("claim:"+messageID, userID, claimTTLSeconds); err != nil {
			log.Printf("Service A: redis SET failed: %v", err)
			http.Error(w, "storage error", http.StatusInternalServerError)
			return
		}

		// Strip userId, attach messageId, preserve everything else.
		delete(payload, "userId")
		payload["messageId"] = messageID

		relayDownstream(w, payload, intermediaryURL, "Service A")
	}
}

// serviceBMessages implements the claim-check consumer.
func serviceBMessages(rdb *redisClient) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}

		body, err := io.ReadAll(r.Body)
		if err != nil {
			http.Error(w, "cannot read body", http.StatusBadRequest)
			return
		}

		var payload map[string]interface{}
		if err := json.Unmarshal(body, &payload); err != nil {
			http.Error(w, "invalid JSON", http.StatusBadRequest)
			return
		}

		// Reject payloads that already carry userId.
		if _, present := payload["userId"]; present {
			http.Error(w, "userId not allowed", http.StatusBadRequest)
			return
		}

		messageID, ok := nonEmptyString(payload["messageId"])
		if !ok {
			http.Error(w, "messageId is required", http.StatusBadRequest)
			return
		}

		claimKey := "claim:" + messageID
		userID, err := rdb.get(claimKey)
		if err == errNil {
			http.Error(w, "claim not found", http.StatusNotFound)
			return
		}
		if err != nil {
			log.Printf("Service B: redis GET failed: %v", err)
			http.Error(w, "storage error", http.StatusInternalServerError)
			return
		}

		// Strip messageId, restore userId, preserve everything else.
		delete(payload, "messageId")
		payload["userId"] = userID

		status, respBody, reachable := postJSON(finalURL, payload)
		if !reachable {
			log.Printf("Service B: final endpoint unreachable")
			// Retain the claim so the message can be retried.
			http.Error(w, "bad gateway", http.StatusBadGateway)
			return
		}

		if status >= 200 && status < 300 {
			// Only delete the claim after a successful delivery.
			if err := rdb.del(claimKey); err != nil {
				log.Printf("Service B: redis DEL failed: %v", err)
			}
			w.WriteHeader(http.StatusAccepted)
			return
		}

		// Relay the exact downstream 4xx/5xx status and body; retain the claim.
		relayStatusAndBody(w, status, respBody)
	}
}

// relayDownstream POSTs payload to url and maps the downstream response onto the
// caller's response per the shared response contract.
func relayDownstream(w http.ResponseWriter, payload map[string]interface{}, url, who string) {
	status, respBody, reachable := postJSON(url, payload)
	if !reachable {
		log.Printf("%s: downstream %s unreachable", who, url)
		http.Error(w, "bad gateway", http.StatusBadGateway)
		return
	}
	if status >= 200 && status < 300 {
		w.WriteHeader(http.StatusAccepted)
		return
	}
	relayStatusAndBody(w, status, respBody)
}

func relayStatusAndBody(w http.ResponseWriter, status int, body []byte) {
	w.WriteHeader(status)
	w.Write(body)
}

// postJSON POSTs the payload as JSON. reachable is false when the downstream
// could not be contacted at all.
func postJSON(url string, payload map[string]interface{}) (status int, body []byte, reachable bool) {
	data, err := json.Marshal(payload)
	if err != nil {
		return 0, nil, false
	}
	resp, err := httpClient.Post(url, "application/json", bytes.NewReader(data))
	if err != nil {
		return 0, nil, false
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, b, true
}
