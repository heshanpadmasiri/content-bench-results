package main

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"io"
	"log"
	"net/http"
	"time"

	_ "github.com/lib/pq"
)

const (
	listenAddr     = ":60045"
	dbDSN          = "host=127.0.0.1 port=60046 dbname=tokenbench user=tokenbench password=tokenbench sslmode=disable"
	downstreamURL  = "http://127.0.0.1:60047/enriched-messages"
	requestTimeout = 10 * time.Second
)

// address mirrors the enrichment shape added to the message.
type address struct {
	Street     string `json:"street"`
	City       string `json:"city"`
	State      string `json:"state"`
	PostalCode string `json:"postalCode"`
	Country    string `json:"country"`
}

var (
	db         *sql.DB
	httpClient = &http.Client{Timeout: requestTimeout}
)

func main() {
	var err error
	db, err = sql.Open("postgres", dbDSN)
	if err != nil {
		log.Fatalf("open db: %v", err)
	}
	defer db.Close()

	mux := http.NewServeMux()
	mux.HandleFunc("/health", handleHealth)
	mux.HandleFunc("/messages", handleMessages)

	log.Printf("listening on %s", listenAddr)
	if err := http.ListenAndServe(listenAddr, mux); err != nil {
		log.Fatalf("server: %v", err)
	}
}

func handleHealth(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	w.WriteHeader(http.StatusOK)
	_, _ = io.WriteString(w, "ok")
}

func handleMessages(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	body, err := io.ReadAll(r.Body)
	if err != nil {
		http.Error(w, "cannot read body", http.StatusBadRequest)
		return
	}

	// Decode preserving all top-level fields and order-independent structure.
	var msg map[string]json.RawMessage
	dec := json.NewDecoder(bytes.NewReader(body))
	if err := dec.Decode(&msg); err != nil {
		http.Error(w, "malformed JSON", http.StatusBadRequest)
		return
	}
	// Reject trailing data after the first JSON value.
	if dec.More() {
		http.Error(w, "trailing JSON", http.StatusBadRequest)
		return
	}
	if _, err := dec.Token(); err != io.EOF {
		http.Error(w, "trailing JSON", http.StatusBadRequest)
		return
	}

	// Reject an existing top-level address field.
	if _, ok := msg["address"]; ok {
		http.Error(w, "address already present", http.StatusBadRequest)
		return
	}

	// The user object must exist and be a JSON object.
	rawUser, ok := msg["user"]
	if !ok {
		http.Error(w, "missing user", http.StatusBadRequest)
		return
	}
	var user map[string]json.RawMessage
	if err := json.Unmarshal(rawUser, &user); err != nil {
		http.Error(w, "invalid user", http.StatusBadRequest)
		return
	}

	// Reject a nested user.address field.
	if _, ok := user["address"]; ok {
		http.Error(w, "user.address already present", http.StatusBadRequest)
		return
	}

	// user.id must be a non-empty string.
	rawID, ok := user["id"]
	if !ok {
		http.Error(w, "missing user.id", http.StatusBadRequest)
		return
	}
	var userID string
	if err := json.Unmarshal(rawID, &userID); err != nil {
		http.Error(w, "invalid user.id", http.StatusBadRequest)
		return
	}
	if userID == "" {
		http.Error(w, "empty user.id", http.StatusBadRequest)
		return
	}

	// Database lookup.
	addr, err := lookupAddress(r.Context(), userID)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			http.Error(w, "user not found", http.StatusNotFound)
			return
		}
		log.Printf("db lookup for %q: %v", userID, err)
		http.Error(w, "database unavailable", http.StatusServiceUnavailable)
		return
	}

	// Enrich: add top-level address, preserving everything else.
	addrJSON, err := json.Marshal(addr)
	if err != nil {
		http.Error(w, "internal error", http.StatusInternalServerError)
		return
	}
	msg["address"] = addrJSON

	enriched, err := json.Marshal(msg)
	if err != nil {
		http.Error(w, "internal error", http.StatusInternalServerError)
		return
	}

	// Forward downstream.
	forward(w, r.Context(), enriched)
}

func lookupAddress(ctx context.Context, userID string) (address, error) {
	var a address
	const q = `SELECT street, city, state, postal_code, country FROM user_addresses WHERE user_id = $1`
	err := db.QueryRowContext(ctx, q, userID).Scan(&a.Street, &a.City, &a.State, &a.PostalCode, &a.Country)
	if err != nil {
		return address{}, err
	}
	return a, nil
}

func forward(w http.ResponseWriter, ctx context.Context, enriched []byte) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, downstreamURL, bytes.NewReader(enriched))
	if err != nil {
		http.Error(w, "internal error", http.StatusInternalServerError)
		return
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := httpClient.Do(req)
	if err != nil {
		log.Printf("downstream unreachable: %v", err)
		http.Error(w, "downstream unreachable", http.StatusBadGateway)
		return
	}
	defer resp.Body.Close()

	respBody, _ := io.ReadAll(resp.Body)

	switch {
	case resp.StatusCode >= 200 && resp.StatusCode < 300:
		w.WriteHeader(http.StatusAccepted)
	default:
		// Relay downstream status and body for 4xx/5xx.
		if ct := resp.Header.Get("Content-Type"); ct != "" {
			w.Header().Set("Content-Type", ct)
		}
		w.WriteHeader(resp.StatusCode)
		_, _ = w.Write(respBody)
	}
}
