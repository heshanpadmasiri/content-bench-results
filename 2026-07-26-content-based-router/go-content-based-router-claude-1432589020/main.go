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

const listenAddr = "127.0.0.1:56991"

var backends = map[string]string{
	"order":   "http://127.0.0.1:56992",
	"invoice": "http://127.0.0.1:56993",
}

// hopByHopHeaders are connection-specific headers that must not be forwarded.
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

var httpClient = &http.Client{
	Timeout: 30 * time.Second,
	// Do not follow redirects; relay them to the caller.
	CheckRedirect: func(req *http.Request, via []*http.Request) error {
		return http.ErrUseLastResponse
	},
}

func healthHandler(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte(`{"status":"ok"}`))
}

func messagesHandler(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(r.Body)
	if err != nil {
		http.Error(w, "failed to read request body", http.StatusBadRequest)
		return
	}

	// Validate against the input schema without contacting a backend.
	var parsed map[string]json.RawMessage
	if err := json.Unmarshal(body, &parsed); err != nil {
		http.Error(w, "invalid JSON", http.StatusBadRequest)
		return
	}

	rawType, ok := parsed["messageType"]
	if !ok {
		http.Error(w, "missing required property: messageType", http.StatusBadRequest)
		return
	}

	var messageType string
	if err := json.Unmarshal(rawType, &messageType); err != nil {
		http.Error(w, "messageType must be a string", http.StatusBadRequest)
		return
	}

	origin, ok := backends[messageType]
	if !ok {
		http.Error(w, "messageType must be one of: order, invoice", http.StatusBadRequest)
		return
	}

	// Build the target URL: origin + incoming path + query.
	target := origin + r.URL.RequestURI()

	proxyReq, err := http.NewRequestWithContext(r.Context(), r.Method, target, bytes.NewReader(body))
	if err != nil {
		http.Error(w, "failed to build proxy request", http.StatusBadGateway)
		return
	}

	copyRequestHeaders(proxyReq.Header, r.Header)

	resp, err := httpClient.Do(proxyReq)
	if err != nil {
		http.Error(w, "backend request failed", http.StatusBadGateway)
		return
	}
	defer resp.Body.Close()

	copyResponseHeaders(w.Header(), resp.Header)
	w.WriteHeader(resp.StatusCode)
	_, _ = io.Copy(w, resp.Body)
}

// copyRequestHeaders copies end-to-end request headers, dropping hop-by-hop
// headers, Host, and Content-Length.
func copyRequestHeaders(dst, src http.Header) {
	hop := connectionHopByHop(src)
	for name, values := range src {
		lower := strings.ToLower(name)
		if hopByHopHeaders[lower] || hop[lower] {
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

// copyResponseHeaders copies end-to-end response headers, dropping hop-by-hop
// and Content-Length (Go sets it based on the relayed body).
func copyResponseHeaders(dst, src http.Header) {
	hop := connectionHopByHop(src)
	for name, values := range src {
		lower := strings.ToLower(name)
		if hopByHopHeaders[lower] || hop[lower] {
			continue
		}
		if lower == "content-length" {
			continue
		}
		for _, v := range values {
			dst.Add(name, v)
		}
	}
}

// connectionHopByHop returns headers named in the Connection header, which are
// themselves hop-by-hop per RFC 7230.
func connectionHopByHop(h http.Header) map[string]bool {
	result := map[string]bool{}
	for _, token := range h.Values("Connection") {
		for _, part := range strings.Split(token, ",") {
			part = strings.ToLower(strings.TrimSpace(part))
			if part != "" {
				result[part] = true
			}
		}
	}
	return result
}

func main() {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /health", healthHandler)
	mux.HandleFunc("POST /messages", messagesHandler)

	log.Printf("content-based router listening on %s", listenAddr)
	if err := http.ListenAndServe(listenAddr, mux); err != nil {
		log.Fatalf("server error: %v", err)
	}
}
