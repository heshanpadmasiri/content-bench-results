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

// Fixed configuration for the benchmark.
const (
	serviceAAddr = ":52756"
	serviceBAddr = ":52757"

	redisAddr = "127.0.0.1:52758"

	intermediaryURL = "http://127.0.0.1:52759/claimed-messages"
	finalURL        = "http://127.0.0.1:52760/deliveries"

	claimKeyPrefix = "claim:"
	claimTTL       = 5 * time.Minute
)

var (
	rdb        = newRedisClient(redisAddr)
	httpClient = &http.Client{Timeout: 10 * time.Second}
)

func main() {
	muxA := http.NewServeMux()
	muxA.HandleFunc("/health", handleHealth)
	muxA.HandleFunc("/messages", handleServiceA)

	muxB := http.NewServeMux()
	muxB.HandleFunc("/health", handleHealth)
	muxB.HandleFunc("/messages", handleServiceB)

	srvA := &http.Server{Addr: serviceAAddr, Handler: muxA}
	srvB := &http.Server{Addr: serviceBAddr, Handler: muxB}

	errCh := make(chan error, 2)
	go func() {
		log.Printf("Service A listening on %s", serviceAAddr)
		errCh <- srvA.ListenAndServe()
	}()
	go func() {
		log.Printf("Service B listening on %s", serviceBAddr)
		errCh <- srvB.ListenAndServe()
	}()

	// Exit if either listener fails.
	log.Fatal(<-errCh)
}

func handleHealth(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	w.WriteHeader(http.StatusOK)
	w.Write([]byte("ok"))
}

// ---- Service A ----

func handleServiceA(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	body, err := io.ReadAll(r.Body)
	if err != nil {
		http.Error(w, "cannot read body", http.StatusBadRequest)
		return
	}

	// Decode into an ordered-agnostic map that preserves every field's raw
	// value exactly.
	obj, err := decodeObject(body)
	if err != nil {
		http.Error(w, "invalid JSON object", http.StatusBadRequest)
		return
	}

	// Must not already contain claim-check fields.
	if _, ok := obj["messageId"]; ok {
		http.Error(w, "messageId not allowed on input", http.StatusBadRequest)
		return
	}
	if _, ok := obj["deliveryAddress"]; ok {
		http.Error(w, "deliveryAddress not allowed on input", http.StatusBadRequest)
		return
	}

	// Validate userId.
	userID, ok := nonEmptyString(obj, "userId")
	if !ok {
		http.Error(w, "userId must be a non-empty string", http.StatusBadRequest)
		return
	}

	// Validate userName.
	if _, ok := nonEmptyString(obj, "userName"); !ok {
		http.Error(w, "userName must be a non-empty string", http.StatusBadRequest)
		return
	}

	// Validate userAddress object.
	if !validAddress(obj["userAddress"]) {
		http.Error(w, "userAddress is missing or invalid", http.StatusBadRequest)
		return
	}

	// Generate an opaque message ID unrelated to the user ID.
	messageID, err := generateMessageID()
	if err != nil {
		http.Error(w, "internal error", http.StatusInternalServerError)
		return
	}

	// Store only the userId in Redis with a TTL.
	if err := rdb.SetEX(claimKeyPrefix+messageID, userID, claimTTL); err != nil {
		log.Printf("Service A: redis SET failed: %v", err)
		http.Error(w, "storage error", http.StatusInternalServerError)
		return
	}

	// Swap userId for messageId, preserving all other fields.
	delete(obj, "userId")
	obj["messageId"] = mustMarshal(messageID)

	forward, err := json.Marshal(obj)
	if err != nil {
		http.Error(w, "internal error", http.StatusInternalServerError)
		return
	}

	relayDownstream(w, intermediaryURL, forward)
}

// ---- Service B ----

func handleServiceB(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	body, err := io.ReadAll(r.Body)
	if err != nil {
		http.Error(w, "cannot read body", http.StatusBadRequest)
		return
	}

	obj, err := decodeObject(body)
	if err != nil {
		http.Error(w, "invalid JSON object", http.StatusBadRequest)
		return
	}

	// Must not already contain a restored user field.
	if _, ok := obj["userId"]; ok {
		http.Error(w, "userId not allowed on input", http.StatusBadRequest)
		return
	}

	messageID, ok := nonEmptyString(obj, "messageId")
	if !ok {
		http.Error(w, "messageId must be a non-empty string", http.StatusBadRequest)
		return
	}

	key := claimKeyPrefix + messageID
	userID, err := rdb.Get(key)
	if err == redisNil {
		http.Error(w, "claim not found", http.StatusNotFound)
		return
	}
	if err != nil {
		log.Printf("Service B: redis GET failed: %v", err)
		http.Error(w, "storage error", http.StatusInternalServerError)
		return
	}

	// Swap messageId for the restored userId, preserving all other fields.
	delete(obj, "messageId")
	obj["userId"] = mustMarshal(userID)

	forward, err := json.Marshal(obj)
	if err != nil {
		http.Error(w, "internal error", http.StatusInternalServerError)
		return
	}

	status, respBody, reached := postDownstream(finalURL, forward)
	if !reached {
		w.WriteHeader(http.StatusBadGateway)
		return
	}

	if status >= 200 && status < 300 {
		// Delete the claim only after a successful delivery so failed
		// deliveries can be retried.
		if err := rdb.Del(key); err != nil {
			log.Printf("Service B: redis DEL failed: %v", err)
		}
		w.WriteHeader(http.StatusAccepted)
		return
	}

	// Relay the exact 4xx/5xx status and body; keep the claim for retries.
	relayStatusAndBody(w, status, respBody)
}

// ---- Shared helpers ----

// relayDownstream POSTs body to url and maps the response per the shared
// contract: 2xx -> 202 empty, 4xx/5xx -> exact status+body, unreachable -> 502.
func relayDownstream(w http.ResponseWriter, url string, body []byte) {
	status, respBody, reached := postDownstream(url, body)
	if !reached {
		w.WriteHeader(http.StatusBadGateway)
		return
	}
	if status >= 200 && status < 300 {
		w.WriteHeader(http.StatusAccepted)
		return
	}
	relayStatusAndBody(w, status, respBody)
}

func postDownstream(url string, body []byte) (status int, respBody []byte, reached bool) {
	resp, err := httpClient.Post(url, "application/json", bytes.NewReader(body))
	if err != nil {
		return 0, nil, false
	}
	defer resp.Body.Close()
	respBody, _ = io.ReadAll(resp.Body)
	return resp.StatusCode, respBody, true
}

func relayStatusAndBody(w http.ResponseWriter, status int, body []byte) {
	w.WriteHeader(status)
	w.Write(body)
}

// decodeObject strictly decodes a JSON object into a field->raw-value map,
// rejecting non-object or trailing-garbage input.
func decodeObject(data []byte) (map[string]json.RawMessage, error) {
	dec := json.NewDecoder(bytes.NewReader(data))
	var obj map[string]json.RawMessage
	if err := dec.Decode(&obj); err != nil {
		return nil, err
	}
	if obj == nil {
		return nil, io.ErrUnexpectedEOF
	}
	// Reject trailing content after the object.
	if dec.More() {
		return nil, io.ErrUnexpectedEOF
	}
	return obj, nil
}

// nonEmptyString parses obj[field] as a JSON string and reports whether it is
// present and non-empty.
func nonEmptyString(obj map[string]json.RawMessage, field string) (string, bool) {
	raw, ok := obj[field]
	if !ok {
		return "", false
	}
	var s string
	if err := json.Unmarshal(raw, &s); err != nil {
		return "", false
	}
	if s == "" {
		return "", false
	}
	return s, true
}

// validAddress reports whether raw is a JSON object with non-empty string
// street, city, state, postalCode, and country fields.
func validAddress(raw json.RawMessage) bool {
	if len(raw) == 0 {
		return false
	}
	var addr map[string]json.RawMessage
	if err := json.Unmarshal(raw, &addr); err != nil || addr == nil {
		return false
	}
	for _, f := range []string{"street", "city", "state", "postalCode", "country"} {
		if _, ok := nonEmptyString(addr, f); !ok {
			return false
		}
	}
	return true
}

func generateMessageID() (string, error) {
	buf := make([]byte, 16)
	if _, err := rand.Read(buf); err != nil {
		return "", err
	}
	return "message-" + hex.EncodeToString(buf), nil
}

func mustMarshal(v interface{}) json.RawMessage {
	b, err := json.Marshal(v)
	if err != nil {
		// A plain string never fails to marshal.
		panic(err)
	}
	return b
}
