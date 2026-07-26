package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"log"
	"net/http"

	"github.com/redis/go-redis/v9"
)

const (
	serviceAPort = "52530"
	serviceBPort = "52531"

	redisAddr = "127.0.0.1:52532"
	redisDB   = 0

	intermediaryURL = "http://127.0.0.1:52533/claimed-messages"
	finalURL        = "http://127.0.0.1:52534/deliveries"

	claimTTL = 5 * 60 // seconds
)

// generateMessageID returns a unique, opaque message identifier that is not
// derived from any user-supplied value.
func generateMessageID() (string, error) {
	buf := make([]byte, 16)
	if _, err := rand.Read(buf); err != nil {
		return "", err
	}
	return "message-" + hex.EncodeToString(buf), nil
}

func newRedisClient() *redis.Client {
	return redis.NewClient(&redis.Options{
		Addr: redisAddr,
		DB:   redisDB,
	})
}

func main() {
	rdb := newRedisClient()
	defer rdb.Close()

	muxA := http.NewServeMux()
	registerServiceA(muxA, rdb)

	muxB := http.NewServeMux()
	registerServiceB(muxB, rdb)

	errCh := make(chan error, 2)

	go func() {
		log.Printf("Service A listening on :%s", serviceAPort)
		errCh <- http.ListenAndServe(":"+serviceAPort, muxA)
	}()

	go func() {
		log.Printf("Service B listening on :%s", serviceBPort)
		errCh <- http.ListenAndServe(":"+serviceBPort, muxB)
	}()

	log.Fatal(<-errCh)
}

// healthHandler reports readiness. It confirms Redis connectivity so callers
// only receive a 2xx when the service can actually serve requests.
func healthHandler(rdb *redis.Client) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), redisPingTimeout)
		defer cancel()
		if err := rdb.Ping(ctx).Err(); err != nil {
			http.Error(w, "not ready", http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
	}
}
