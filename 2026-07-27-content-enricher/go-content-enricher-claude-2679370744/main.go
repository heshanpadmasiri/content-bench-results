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
	listenAddr     = ":59928"
	dbDSN          = "host=127.0.0.1 port=59929 dbname=tokenbench user=tokenbench password=tokenbench sslmode=disable"
	downstreamURL  = "http://127.0.0.1:59930/enriched-messages"
	requestTimeout = 10 * time.Second
)

// address mirrors a row of the user_addresses table, with JSON field names
// matching the enriched message contract.
type address struct {
	Street     string `json:"street"`
	City       string `json:"city"`
	State      string `json:"state"`
	PostalCode string `json:"postalCode"`
	Country    string `json:"country"`
}

type server struct {
	db         *sql.DB
	httpClient *http.Client
}

func main() {
	db, err := sql.Open("postgres", dbDSN)
	if err != nil {
		log.Fatalf("failed to open database: %v", err)
	}
	defer db.Close()

	db.SetMaxOpenConns(10)
	db.SetMaxIdleConns(5)
	db.SetConnMaxLifetime(5 * time.Minute)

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
}

func (s *server) handleMessages(w http.ResponseWriter, r *http.Request) {
	defer r.Body.Close()

	raw, err := io.ReadAll(io.LimitReader(r.Body, 10<<20))
	if err != nil {
		http.Error(w, "failed to read request body", http.StatusBadRequest)
		return
	}

	// Decode into a generic map so every original field is preserved.
	var msg map[string]json.RawMessage
	dec := json.NewDecoder(bytes.NewReader(raw))
	if err := dec.Decode(&msg); err != nil {
		http.Error(w, "malformed JSON", http.StatusBadRequest)
		return
	}
	// Reject any trailing content after the first JSON value.
	if _, err := dec.Token(); err != io.EOF {
		http.Error(w, "malformed JSON: trailing content", http.StatusBadRequest)
		return
	}

	userID, ok := extractUserID(msg)
	if !ok {
		http.Error(w, "missing or invalid user.id", http.StatusBadRequest)
		return
	}

	if hasAddressField(msg) {
		http.Error(w, "message already contains an address field", http.StatusBadRequest)
		return
	}

	// Database lookup.
	ctx, cancel := context.WithTimeout(r.Context(), requestTimeout)
	defer cancel()

	addr, err := s.lookupAddress(ctx, userID)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			http.Error(w, "no address found for user", http.StatusNotFound)
			return
		}
		log.Printf("database lookup failed for user %q: %v", userID, err)
		http.Error(w, "database unavailable", http.StatusServiceUnavailable)
		return
	}

	// Enrich: add the top-level address field, preserving all originals.
	addrJSON, err := json.Marshal(addr)
	if err != nil {
		http.Error(w, "failed to encode address", http.StatusInternalServerError)
		return
	}
	msg["address"] = addrJSON

	enriched, err := json.Marshal(msg)
	if err != nil {
		http.Error(w, "failed to encode enriched message", http.StatusInternalServerError)
		return
	}

	s.forwardDownstream(w, ctx, enriched)
}

// extractUserID returns the user.id if the message contains a "user" object
// with a non-empty string "id" field.
func extractUserID(msg map[string]json.RawMessage) (string, bool) {
	rawUser, ok := msg["user"]
	if !ok {
		return "", false
	}
	var user map[string]json.RawMessage
	if err := json.Unmarshal(rawUser, &user); err != nil {
		return "", false
	}
	rawID, ok := user["id"]
	if !ok {
		return "", false
	}
	var id string
	if err := json.Unmarshal(rawID, &id); err != nil {
		return "", false
	}
	if id == "" {
		return "", false
	}
	return id, true
}

// hasAddressField reports whether the message contains a top-level "address"
// field or a nested "user.address" field.
func hasAddressField(msg map[string]json.RawMessage) bool {
	if _, ok := msg["address"]; ok {
		return true
	}
	if rawUser, ok := msg["user"]; ok {
		var user map[string]json.RawMessage
		if err := json.Unmarshal(rawUser, &user); err == nil {
			if _, ok := user["address"]; ok {
				return true
			}
		}
	}
	return false
}

func (s *server) lookupAddress(ctx context.Context, userID string) (address, error) {
	const q = `SELECT street, city, state, postal_code, country
	           FROM user_addresses WHERE user_id = $1`
	var a address
	err := s.db.QueryRowContext(ctx, q, userID).Scan(
		&a.Street, &a.City, &a.State, &a.PostalCode, &a.Country,
	)
	if err != nil {
		return address{}, err
	}
	return a, nil
}

func (s *server) forwardDownstream(w http.ResponseWriter, ctx context.Context, body []byte) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, downstreamURL, bytes.NewReader(body))
	if err != nil {
		http.Error(w, "failed to build downstream request", http.StatusBadGateway)
		return
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := s.httpClient.Do(req)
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
		// Relay downstream 4xx/5xx status and body.
		if ct := resp.Header.Get("Content-Type"); ct != "" {
			w.Header().Set("Content-Type", ct)
		}
		w.WriteHeader(resp.StatusCode)
		if len(respBody) > 0 {
			if _, err := w.Write(respBody); err != nil {
				log.Printf("failed to relay downstream body: %v", err)
			}
		}
	}
}
