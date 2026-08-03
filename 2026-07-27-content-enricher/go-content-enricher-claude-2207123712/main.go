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
	listenAddr     = ":60166"
	dbDSN          = "host=127.0.0.1 port=60167 dbname=tokenbench user=tokenbench password=tokenbench sslmode=disable"
	downstreamURL  = "http://127.0.0.1:60168/enriched-messages"
	requestTimeout = 10 * time.Second
)

type address struct {
	Street     string `json:"street"`
	City       string `json:"city"`
	State      string `json:"state"`
	PostalCode string `json:"postalCode"`
	Country    string `json:"country"`
}

var errUserNotFound = errors.New("user not found")

type server struct {
	db         *sql.DB
	httpClient *http.Client
}

func main() {
	db, err := sql.Open("postgres", dbDSN)
	if err != nil {
		log.Fatalf("open database: %v", err)
	}
	defer db.Close()

	srv := &server{
		db:         db,
		httpClient: &http.Client{Timeout: requestTimeout},
	}

	mux := http.NewServeMux()
	mux.HandleFunc("GET /health", srv.handleHealth)
	mux.HandleFunc("POST /messages", srv.handleMessages)

	log.Printf("listening on %s", listenAddr)
	if err := http.ListenAndServe(listenAddr, mux); err != nil {
		log.Fatalf("server error: %v", err)
	}
}

func (s *server) handleHealth(w http.ResponseWriter, r *http.Request) {
	w.WriteHeader(http.StatusOK)
	_, _ = io.WriteString(w, "ok")
}

func (s *server) handleMessages(w http.ResponseWriter, r *http.Request) {
	defer r.Body.Close()
	raw, err := io.ReadAll(r.Body)
	if err != nil {
		http.Error(w, "cannot read request body", http.StatusBadRequest)
		return
	}

	// Decode into a generic map so all original fields are preserved.
	var msg map[string]json.RawMessage
	dec := json.NewDecoder(bytes.NewReader(raw))
	if err := dec.Decode(&msg); err != nil || msg == nil {
		http.Error(w, "malformed JSON", http.StatusBadRequest)
		return
	}
	// Reject trailing data after the first JSON value.
	if dec.More() {
		http.Error(w, "malformed JSON", http.StatusBadRequest)
		return
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		http.Error(w, "malformed JSON", http.StatusBadRequest)
		return
	}

	// Reject if a top-level "address" field already exists.
	if _, exists := msg["address"]; exists {
		http.Error(w, "address field already present", http.StatusBadRequest)
		return
	}

	// Validate the user object and its id.
	userRaw, ok := msg["user"]
	if !ok {
		http.Error(w, "missing user object", http.StatusBadRequest)
		return
	}
	var user map[string]json.RawMessage
	if err := json.Unmarshal(userRaw, &user); err != nil || user == nil {
		http.Error(w, "invalid user object", http.StatusBadRequest)
		return
	}

	// Reject if a nested "user.address" field already exists.
	if _, exists := user["address"]; exists {
		http.Error(w, "user.address field already present", http.StatusBadRequest)
		return
	}

	idRaw, ok := user["id"]
	if !ok {
		http.Error(w, "missing user.id", http.StatusBadRequest)
		return
	}
	var userID string
	if err := json.Unmarshal(idRaw, &userID); err != nil || userID == "" {
		http.Error(w, "invalid user.id", http.StatusBadRequest)
		return
	}

	// Look up the address for this user.
	addr, err := s.lookupAddress(r.Context(), userID)
	if errors.Is(err, errUserNotFound) {
		http.Error(w, "user not found", http.StatusNotFound)
		return
	}
	if err != nil {
		log.Printf("address lookup failed for %q: %v", userID, err)
		http.Error(w, "database unavailable", http.StatusServiceUnavailable)
		return
	}

	// Enrich: add the top-level address field while preserving everything else.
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

	s.forward(w, r, enriched)
}

func (s *server) lookupAddress(ctx context.Context, userID string) (address, error) {
	var addr address
	const q = `SELECT street, city, state, postal_code, country FROM user_addresses WHERE user_id = $1`
	row := s.db.QueryRowContext(ctx, q, userID)
	err := row.Scan(&addr.Street, &addr.City, &addr.State, &addr.PostalCode, &addr.Country)
	if errors.Is(err, sql.ErrNoRows) {
		return address{}, errUserNotFound
	}
	if err != nil {
		return address{}, err
	}
	return addr, nil
}

func (s *server) forward(w http.ResponseWriter, r *http.Request, body []byte) {
	req, err := http.NewRequestWithContext(r.Context(), http.MethodPost, downstreamURL, bytes.NewReader(body))
	if err != nil {
		http.Error(w, "bad gateway", http.StatusBadGateway)
		return
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := s.httpClient.Do(req)
	if err != nil {
		log.Printf("downstream request failed: %v", err)
		http.Error(w, "bad gateway", http.StatusBadGateway)
		return
	}
	defer resp.Body.Close()

	respBody, _ := io.ReadAll(resp.Body)

	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		w.WriteHeader(http.StatusAccepted)
		return
	}

	// Relay 4xx/5xx status and body.
	if ct := resp.Header.Get("Content-Type"); ct != "" {
		w.Header().Set("Content-Type", ct)
	}
	w.WriteHeader(resp.StatusCode)
	_, _ = w.Write(respBody)
}
