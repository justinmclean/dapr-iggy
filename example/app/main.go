// SPDX-License-Identifier: Apache-2.0

// An app that subscribes to the topic orders through Dapr and prints what comes.
package main

import (
	"encoding/json"
	"log"
	"net/http"
	"time"
)

func main() {
	http.HandleFunc("GET /dapr/subscribe", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode([]map[string]string{
			{"pubsubname": "orders-pubsub", "topic": "orders", "route": "/orders"},
		})
	})
	http.HandleFunc("POST /orders", func(_ http.ResponseWriter, r *http.Request) {
		var event struct {
			Data any `json:"data"`
		}
		if err := json.NewDecoder(r.Body).Decode(&event); err != nil {
			log.Printf("cannot read the event: %v", err)
			return
		}
		log.Printf("received order %v", event.Data)
	})
	server := &http.Server{Addr: ":8080", ReadHeaderTimeout: 5 * time.Second}
	log.Fatal(server.ListenAndServe())
}
