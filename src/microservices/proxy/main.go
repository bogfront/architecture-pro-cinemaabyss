package main

import (
	"io"
	"log"
	"math/rand"
	"net/http"
	"os"
	"strconv"
	"strings"
)

var (
	monolithURL        string
	moviesServiceURL   string
	eventsServiceURL   string
	gradualMigration   bool
	moviesMigPercent   int
)

func main() {
	monolithURL = getEnv("MONOLITH_URL", "http://localhost:8080")
	moviesServiceURL = getEnv("MOVIES_SERVICE_URL", "http://localhost:8081")
	eventsServiceURL = getEnv("EVENTS_SERVICE_URL", "http://localhost:8082")
	gradualMigration = getEnv("GRADUAL_MIGRATION", "false") == "true"
	moviesMigPercent, _ = strconv.Atoi(getEnv("MOVIES_MIGRATION_PERCENT", "0"))

	http.HandleFunc("/", proxyHandler)

	port := getEnv("PORT", "8000")
	log.Printf("Strangler Fig Proxy starting on port %s", port)
	log.Printf("Gradual migration: %v, Movies migration percent: %d%%", gradualMigration, moviesMigPercent)
	log.Fatal(http.ListenAndServe(":"+port, nil))
}

func getEnv(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func proxyHandler(w http.ResponseWriter, r *http.Request) {
	path := r.URL.Path

	if path == "/health" {
		w.Header().Set("Content-Type", "text/plain")
		w.Write([]byte("Strangler Fig Proxy is healthy"))
		return
	}

	var targetURL string

	switch {
	case strings.HasPrefix(path, "/api/events"):
		targetURL = eventsServiceURL
	case strings.HasPrefix(path, "/api/movies"):
		targetURL = resolveMoviesTarget()
	default:
		targetURL = monolithURL
	}

	forwardRequest(w, r, targetURL)
}

func resolveMoviesTarget() string {
	if !gradualMigration {
		return moviesServiceURL
	}
	if rand.Intn(100) < moviesMigPercent {
		log.Println("Routing /api/movies -> movies-service (microservice)")
		return moviesServiceURL
	}
	log.Println("Routing /api/movies -> monolith")
	return monolithURL
}

func forwardRequest(w http.ResponseWriter, r *http.Request, targetBase string) {
	targetURL := targetBase + r.URL.RequestURI()

	req, err := http.NewRequest(r.Method, targetURL, r.Body)
	if err != nil {
		http.Error(w, "Failed to create request", http.StatusInternalServerError)
		return
	}
	req.Header = r.Header.Clone()

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		log.Printf("Error forwarding to %s: %v", targetURL, err)
		http.Error(w, "Service unavailable", http.StatusBadGateway)
		return
	}
	defer resp.Body.Close()

	for k, vals := range resp.Header {
		for _, v := range vals {
			w.Header().Add(k, v)
		}
	}
	w.WriteHeader(resp.StatusCode)
	io.Copy(w, resp.Body)
}
