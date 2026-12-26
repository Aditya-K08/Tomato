package main

import (
	"context"
	"log"
	"net/http"
	"os"
	"strings"
	"time"

	"tomato/internal/api"
	"tomato/internal/dispatch"
)

func main() {
	address := os.Getenv("HTTP_ADDR")
	if address == "" {
		address = ":8080"
	}
	webhookSecret := os.Getenv("PAYMENT_WEBHOOK_SECRET")
	if webhookSecret == "" {
		webhookSecret = "whsec_aiopen_r2_test"
	}

	store := api.NewOrderStore()
	queue := dispatch.NewQueue()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	worker := dispatch.NewWorker(queue, store)
	for i := 0; i < 8; i++ {
		go worker.Run(ctx)
	}

	server := &http.Server{
		Addr: address,
		Handler: api.NewHandler(api.HandlerOptions{
			Store:            store,
			Dispatcher:       queue,
			EnableEvalActors: strings.EqualFold(os.Getenv("ENABLE_EVAL_ACTORS"), "true"),
			PaymentSecret:    webhookSecret,
		}),
		ReadHeaderTimeout: 5 * time.Second,
	}
	log.Printf("Tomato API listening on %s", address)
	if err := server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		log.Fatal(err)
	}
}
