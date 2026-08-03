package main

import (
	"bytes"
	"encoding/json"
	"io"
	"log"
	"net/http"
	"strings"
)

const listenAddr = ":56927"

var backends = map[string]string{
	"order":   "http://127.0.0.1:56928",
	"invoice": "http://127.0.0.1:56929",
}

// hopByHopHeaders are headers that must not be forwarded end-to-end.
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

var httpClient = &http.Client{}

func main() {
	mux := http.NewServeMux()
	mux.HandleFunc("/health", healthHandler)
	mux.HandleFunc("/messages", messagesHandler)

	log.Printf("listening on %s", listenAddr)
	if err := http.ListenAndServe(listenAddr, mux); err != nil {
		log.Fatalf("server error: %v", err)
	}
}

func healthHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte(`{"status":"ok"}`))
}

func messagesHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	body, err := io.ReadAll(r.Body)
	if err != nil {
		http.Error(w, "failed to read request body", http.StatusBadRequest)
		return
	}
	_ = r.Body.Close()

	messageType, ok := validate(body)
	if !ok {
		http.Error(w, "invalid request", http.StatusBadRequest)
		return
	}

	origin := backends[messageType]

	// Build the target URL: origin + incoming path + query.
	targetURL := origin + r.URL.Path
	if r.URL.RawQuery != "" {
		targetURL += "?" + r.URL.RawQuery
	}

	outReq, err := http.NewRequest(r.Method, targetURL, bytes.NewReader(body))
	if err != nil {
		http.Error(w, "failed to build backend request", http.StatusBadGateway)
		return
	}

	copyHeaders(outReq.Header, r.Header)

	resp, err := httpClient.Do(outReq)
	if err != nil {
		http.Error(w, "backend request failed", http.StatusBadGateway)
		return
	}
	defer resp.Body.Close()

	copyHeaders(w.Header(), resp.Header)
	w.WriteHeader(resp.StatusCode)
	_, _ = io.Copy(w, resp.Body)
}

// validate parses the body as JSON and enforces the input schema.
// It returns the messageType and whether the request is valid.
func validate(body []byte) (string, bool) {
	dec := json.NewDecoder(bytes.NewReader(body))
	var raw map[string]json.RawMessage
	if err := dec.Decode(&raw); err != nil {
		return "", false
	}
	// Reject trailing content after the JSON value (e.g. "{...} {}").
	if dec.More() {
		return "", false
	}

	mtRaw, present := raw["messageType"]
	if !present {
		return "", false
	}

	var mt string
	if err := json.Unmarshal(mtRaw, &mt); err != nil {
		return "", false
	}

	if mt != "order" && mt != "invoice" {
		return "", false
	}

	return mt, true
}

// copyHeaders copies end-to-end headers from src to dst, dropping
// hop-by-hop headers, Host, and Content-Length.
func copyHeaders(dst, src http.Header) {
	// Headers named in the Connection header are also hop-by-hop.
	connectionTokens := map[string]bool{}
	for _, v := range src.Values("Connection") {
		for _, tok := range strings.Split(v, ",") {
			tok = strings.TrimSpace(strings.ToLower(tok))
			if tok != "" {
				connectionTokens[tok] = true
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
