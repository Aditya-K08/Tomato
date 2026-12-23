# Tomato Distributed Systems Backend

A Go starter project for the Tomato order dispatch and tracking backend.

## Run

```sh
go run ./cmd/server
```

Then open `http://localhost:8080/` to see the hello response.

## Planned modules

- `cmd/server`: HTTP server entry point
- `internal/api`: HTTP handlers and API routing
- `internal/dispatch`: asynchronous order dispatch worker
- `internal/riders`: rider availability, capacity, and location ingestion
- `internal/realtime`: customer tracking stream (SSE)
- `internal/payments`: payment webhook handling
