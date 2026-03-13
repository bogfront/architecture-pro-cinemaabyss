package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/segmentio/kafka-go"
)

var kafkaBrokers []string

const (
	topicMovieEvents   = "movie-events"
	topicUserEvents    = "user-events"
	topicPaymentEvents = "payment-events"
)

type Event struct {
	ID        string      `json:"id"`
	Type      string      `json:"type"`
	Timestamp string      `json:"timestamp"`
	Payload   interface{} `json:"payload"`
}

type EventResponse struct {
	Status    string `json:"status"`
	Partition int    `json:"partition"`
	Offset    int64  `json:"offset"`
	Event     Event  `json:"event"`
}

func main() {
	brokers := os.Getenv("KAFKA_BROKERS")
	if brokers == "" {
		brokers = "localhost:9092"
	}
	kafkaBrokers = strings.Split(brokers, ",")

	go startConsumer(topicMovieEvents)
	go startConsumer(topicUserEvents)
	go startConsumer(topicPaymentEvents)

	http.HandleFunc("/api/events/health", healthHandler)
	http.HandleFunc("/api/events/movie", movieEventHandler)
	http.HandleFunc("/api/events/user", userEventHandler)
	http.HandleFunc("/api/events/payment", paymentEventHandler)

	port := os.Getenv("PORT")
	if port == "" {
		port = "8082"
	}
	log.Printf("Events service starting on port %s", port)
	log.Fatal(http.ListenAndServe(":"+port, nil))
}

func healthHandler(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]bool{"status": true})
}

func movieEventHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	var payload map[string]interface{}
	if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	movieID := fmt.Sprintf("%v", payload["movie_id"])
	action := fmt.Sprintf("%v", payload["action"])
	event := Event{
		ID:        fmt.Sprintf("movie-%s-%s", movieID, action),
		Type:      "movie",
		Timestamp: time.Now().UTC().Format(time.RFC3339),
		Payload:   payload,
	}

	partition, offset, err := publishEvent(topicMovieEvents, event)
	if err != nil {
		log.Printf("Error publishing movie event: %v", err)
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	respondWithEvent(w, event, partition, offset)
}

func userEventHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	var payload map[string]interface{}
	if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	userID := fmt.Sprintf("%v", payload["user_id"])
	action := fmt.Sprintf("%v", payload["action"])
	event := Event{
		ID:        fmt.Sprintf("user-%s-%s", userID, action),
		Type:      "user",
		Timestamp: time.Now().UTC().Format(time.RFC3339),
		Payload:   payload,
	}

	partition, offset, err := publishEvent(topicUserEvents, event)
	if err != nil {
		log.Printf("Error publishing user event: %v", err)
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	respondWithEvent(w, event, partition, offset)
}

func paymentEventHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	var payload map[string]interface{}
	if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	paymentID := fmt.Sprintf("%v", payload["payment_id"])
	status := fmt.Sprintf("%v", payload["status"])
	event := Event{
		ID:        fmt.Sprintf("payment-%s-%s", paymentID, status),
		Type:      "payment",
		Timestamp: time.Now().UTC().Format(time.RFC3339),
		Payload:   payload,
	}

	partition, offset, err := publishEvent(topicPaymentEvents, event)
	if err != nil {
		log.Printf("Error publishing payment event: %v", err)
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	respondWithEvent(w, event, partition, offset)
}

func publishEvent(topic string, event Event) (int, int64, error) {
	data, err := json.Marshal(event)
	if err != nil {
		return 0, 0, err
	}

	writer := &kafka.Writer{
		Addr:         kafka.TCP(kafkaBrokers...),
		Topic:        topic,
		Balancer:     &kafka.LeastBytes{},
		RequiredAcks: kafka.RequireOne,
	}
	defer writer.Close()

	msg := kafka.Message{
		Key:   []byte(event.ID),
		Value: data,
	}

	err = writer.WriteMessages(context.Background(), msg)
	if err != nil {
		return 0, 0, err
	}

	log.Printf("[PRODUCER] Published event to topic=%s id=%s", topic, event.ID)
	return 0, 0, nil
}

func respondWithEvent(w http.ResponseWriter, event Event, partition int, offset int64) {
	resp := EventResponse{
		Status:    "success",
		Partition: partition,
		Offset:    offset,
		Event:     event,
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusCreated)
	json.NewEncoder(w).Encode(resp)
}

func startConsumer(topic string) {
	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:     kafkaBrokers,
		Topic:       topic,
		GroupID:     "events-service-group",
		StartOffset: kafka.LastOffset,
	})

	log.Printf("[CONSUMER] Listening on topic: %s", topic)

	for {
		msg, err := reader.ReadMessage(context.Background())
		if err != nil {
			log.Printf("[CONSUMER] Error reading from %s: %v", topic, err)
			time.Sleep(time.Second)
			continue
		}

		var event Event
		if err := json.Unmarshal(msg.Value, &event); err != nil {
			log.Printf("[CONSUMER] Error unmarshalling from %s: %v", topic, err)
			continue
		}

		log.Printf("[CONSUMER] Received event from topic=%s partition=%d offset=%d id=%s type=%s payload=%v",
			topic, msg.Partition, msg.Offset, event.ID, event.Type, event.Payload)
	}
}
