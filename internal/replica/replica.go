// Package replica implements an in-memory primary/secondary inventory lab.
package replica

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"sync"
	"time"
)

type Inventory struct {
	Stock   int    `json:"stock"`
	Version uint64 `json:"version"`
}

type Replica struct {
	mu sync.Mutex
	// gate lets pause wait for any in-flight delivery before returning.
	gate      sync.Mutex
	value     Inventory
	queue     []Inventory
	paused    bool
	role      string
	secondary string
	client    *http.Client
}

func New(role, secondary string) *Replica {
	return NewWithClient(role, secondary, &http.Client{Timeout: 2 * time.Second})
}

// NewWithClient permits exercising the same replication code without TCP sockets.
func NewWithClient(role, secondary string, client *http.Client) *Replica {
	return &Replica{role: role, secondary: secondary, value: Inventory{Stock: 10}, client: client}
}

func (r *Replica) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /inventory", func(w http.ResponseWriter, req *http.Request) {
		r.mu.Lock()
		defer r.mu.Unlock()
		respond(w, r.value)
	})
	if r.role == "primary" {
		mux.HandleFunc("PUT /inventory", r.update)
		mux.HandleFunc("POST /replication/pause", r.pause(true))
		mux.HandleFunc("POST /replication/resume", r.pause(false))
	} else {
		mux.HandleFunc("POST /replication", r.receive)
	}
	return mux
}

func respond(w http.ResponseWriter, value any) {
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(value)
}

func decode(w http.ResponseWriter, req *http.Request, value any) bool {
	decoder := json.NewDecoder(http.MaxBytesReader(w, req.Body, 1024))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(value); err != nil {
		http.Error(w, "invalid JSON body", http.StatusBadRequest)
		return false
	}
	if err := decoder.Decode(new(any)); err != io.EOF {
		http.Error(w, "expected one JSON value", http.StatusBadRequest)
		return false
	}
	return true
}

func (r *Replica) update(w http.ResponseWriter, req *http.Request) {
	var input struct {
		Stock *int `json:"stock"`
	}
	if !decode(w, req, &input) {
		return
	}
	if input.Stock == nil || *input.Stock < 0 {
		http.Error(w, "stock must be a non-negative integer", http.StatusBadRequest)
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.value = Inventory{Stock: *input.Stock, Version: r.value.Version + 1}
	r.queue = append(r.queue, r.value)
	log.Printf("primary accepted stock=%d version=%d", r.value.Stock, r.value.Version)
	respond(w, r.value)
}

func (r *Replica) receive(w http.ResponseWriter, req *http.Request) {
	var input Inventory
	if !decode(w, req, &input) {
		return
	}
	if input.Stock < 0 || input.Version == 0 {
		http.Error(w, "invalid replicated inventory", http.StatusBadRequest)
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	// Retries are idempotent, and delayed deliveries cannot overwrite newer data.
	if input.Version > r.value.Version {
		r.value = input
		log.Printf("secondary applied stock=%d version=%d", input.Stock, input.Version)
	}
	respond(w, r.value)
}

func (r *Replica) pause(paused bool) http.HandlerFunc {
	return func(w http.ResponseWriter, req *http.Request) {
		r.gate.Lock()
		defer r.gate.Unlock()
		r.mu.Lock()
		defer r.mu.Unlock()
		r.paused = paused
		log.Printf("replication paused=%t queued=%d", paused, len(r.queue))
		respond(w, map[string]any{"paused": paused, "queued": len(r.queue)})
	}
}

// Run retries the oldest queued write until delivered; invoke only on the primary.
func (r *Replica) Run(ctx context.Context) {
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if err := r.deliver(ctx); err != nil && ctx.Err() == nil {
				log.Printf("replication pending (will retry): %v", err)
			}
		}
	}
}

func (r *Replica) deliver(ctx context.Context) error {
	r.gate.Lock()
	defer r.gate.Unlock()
	r.mu.Lock()
	if r.paused || len(r.queue) == 0 {
		r.mu.Unlock()
		return nil
	}
	value := r.queue[0]
	r.mu.Unlock()
	body, err := json.Marshal(value)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, r.secondary+"/replication", bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	res, err := r.client.Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		return fmt.Errorf("secondary returned %s", res.Status)
	}
	var ack Inventory
	if err := json.NewDecoder(res.Body).Decode(&ack); err != nil {
		return err
	}
	if ack != value {
		return fmt.Errorf("secondary acknowledgement differs from queued write")
	}
	r.mu.Lock()
	r.queue = r.queue[1:]
	r.mu.Unlock()
	return nil
}
