package main

import (
	"log"
	"net/http"
	"os"
	"time"

	"tomato/internal/api"
)

func main() {
	address := os.Getenv("HTTP_ADDR")
	if address == "" {
		address = ":8080"
	}

	server := &http.Server{
		Addr:              address,
		Handler:           api.NewHandler(api.NewMemoryOrderStore()),
		ReadHeaderTimeout: 5 * time.Second,
	}
	log.Printf("Tomato API listening on %s", address)
	if err := server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		log.Fatal(err)
	}
}
