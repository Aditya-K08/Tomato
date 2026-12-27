package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"time"

	"tomato/internal/simulator"
)

func main() {
	var c simulator.Config
	flag.StringVar(&c.BaseURL, "url", "http://127.0.0.1:8080", "dedicated evaluation API base URL")
	flag.IntVar(&c.Orders, "orders", 200, "order count")
	flag.IntVar(&c.Riders, "riders", 100, "moving rider count")
	flag.DurationVar(&c.Spread, "spread", 45*time.Second, "time over which to submit orders")
	timeout := flag.Duration("timeout", 2*time.Minute, "workload deadline")
	flag.Parse()
	ctx, cancel := context.WithTimeout(context.Background(), *timeout)
	defer cancel()
	start := time.Now()
	stats, err := simulator.Run(ctx, c)
	fmt.Printf("delivered=%d/%d pings=%d concurrent_loads=%d ready_to_accept_p95=%s elapsed=%s\n", stats.Delivered, c.Orders, stats.Pings, stats.Batched, stats.P95Accept.Round(time.Millisecond), time.Since(start).Round(time.Millisecond))
	if err != nil {
		log.Fatal(err)
	}
}
