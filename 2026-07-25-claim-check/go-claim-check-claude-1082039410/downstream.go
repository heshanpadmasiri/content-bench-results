package main

import (
	"bytes"
	"io"
	"net/http"
	"time"
)

const (
	downstreamTimeout = 10 * time.Second
	redisPingTimeout  = 2 * time.Second
)

var httpClient = &http.Client{Timeout: downstreamTimeout}

// fail writes just the given status code with an empty body.
func fail(w http.ResponseWriter, status int) {
	w.WriteHeader(status)
}

// forward POSTs the given JSON body to url and translates the downstream
// outcome onto w according to the shared response contract:
//
//   - any 2xx      -> 202 with an empty body
//   - 4xx or 5xx   -> the exact status and body are relayed
//   - unreachable  -> 502
//
// It returns true only when the downstream returned a 2xx status, so callers
// can perform post-success side effects (such as deleting a claim).
func forward(w http.ResponseWriter, url string, body []byte) bool {
	req, err := http.NewRequest(http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		w.WriteHeader(http.StatusBadGateway)
		return false
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := httpClient.Do(req)
	if err != nil {
		w.WriteHeader(http.StatusBadGateway)
		return false
	}
	defer resp.Body.Close()

	respBody, _ := io.ReadAll(resp.Body)

	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		w.WriteHeader(http.StatusAccepted)
		return true
	}

	// Relay the exact 4xx/5xx status and body.
	if ct := resp.Header.Get("Content-Type"); ct != "" {
		w.Header().Set("Content-Type", ct)
	}
	w.WriteHeader(resp.StatusCode)
	w.Write(respBody)
	return false
}
