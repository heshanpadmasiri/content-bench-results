package main

import (
	"bytes"
	"encoding/json"
	"io"
	"log"
	"net/http"
	"strings"
	"time"
)

const listenAddr = ":56867"

// Backend origins keyed by messageType.
var backends = map[string]string{
	"order":   "http://127.0.0.1:56868",
	"invoice": "http://127.0.0.1:56869",
}

// hop-by-hop headers that must not be forwarded (RFC 7230 section 6.1).
var hopByHopHeaders = map[string]bool{
	"connection":          true,
	"proxy-connection":    true,
	"keep-alive":          true,
	"proxy-authenticate":  true,
	"proxy-authorization": true,
	"te":                  true,
	"trailer":             true,
	"transfer-encoding":   true,
	"upgrade":             true,
}

// httpClient is reused across requests; it does not follow redirects so the
// backend's response is relayed exactly.
var httpClient = &http.Client{
	Timeout: 30 * time.Second,
	CheckRedirect: func(req *http.Request, via []*http.Request) error {
		return http.ErrUseLastResponse
	},
}

func main() {
	mux := http.NewServeMux()
	mux.HandleFunc("/health", handleHealth)
	mux.HandleFunc("/messages", handleMessages)

	srv := &http.Server{
		Addr:    listenAddr,
		Handler: mux,
	}

	log.Printf("content-based router listening on %s", listenAddr)
	if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		log.Fatalf("server error: %v", err)
	}
}

func handleHealth(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte(`{"status":"ok"}`))
}

func handleMessages(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	body, err := io.ReadAll(r.Body)
	if err != nil {
		http.Error(w, `{"error":"failed to read request body"}`, http.StatusBadRequest)
		return
	}

	messageType, ok := validate(body)
	if !ok {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write([]byte(`{"error":"request does not satisfy schema"}`))
		return
	}

	origin := backends[messageType]

	// Build the target URL: origin + incoming path + query.
	target := origin + r.URL.RequestURI()

	outReq, err := http.NewRequestWithContext(r.Context(), r.Method, target, bytes.NewReader(body))
	if err != nil {
		http.Error(w, `{"error":"failed to build backend request"}`, http.StatusBadGateway)
		return
	}

	copyHeaders(outReq.Header, r.Header)

	resp, err := httpClient.Do(outReq)
	if err != nil {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusBadGateway)
		_, _ = w.Write([]byte(`{"error":"backend request failed"}`))
		return
	}
	defer resp.Body.Close()

	copyHeaders(w.Header(), resp.Header)
	w.WriteHeader(resp.StatusCode)
	_, _ = io.Copy(w, resp.Body)
}

// validate checks the body against the input JSON Schema. It returns the
// messageType and whether the request is valid.
func validate(body []byte) (string, bool) {
	var parsed map[string]json.RawMessage
	if err := json.Unmarshal(body, &parsed); err != nil {
		return "", false
	}

	raw, exists := parsed["messageType"]
	if !exists {
		return "", false
	}

	var messageType string
	if err := json.Unmarshal(raw, &messageType); err != nil {
		return "", false
	}

	if messageType != "order" && messageType != "invoice" {
		return "", false
	}

	return messageType, true
}

// copyHeaders copies end-to-end headers from src to dst, dropping hop-by-hop
// headers, Host, and Content-Length. Headers named in the Connection header
// are also treated as hop-by-hop.
func copyHeaders(dst, src http.Header) {
	connectionTokens := map[string]bool{}
	for _, v := range src["Connection"] {
		for _, token := range strings.Split(v, ",") {
			token = strings.TrimSpace(token)
			if token != "" {
				connectionTokens[strings.ToLower(token)] = true
			}
		}
	}

	for name, values := range src {
		lower := strings.ToLower(name)
		if hopByHopHeaders[lower] || connectionTokens[lower] {
			continue
		}
		if lower == "host" || lower == "content-length" {
			continue
		}
		for _, v := range values {
			dst.Add(name, v)
		}
	}
}
