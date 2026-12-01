package main

import (
	"context"
	"flag"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"time"

	"inventorylab/internal/replica"
)

func main() {
	role := flag.String("role", "primary", "primary or secondary")
	addr := flag.String("addr", "127.0.0.1:8080", "HTTP listen address")
	secondary := flag.String("secondary", "http://127.0.0.1:8081", "secondary URL (primary only)")
	flag.Parse()
	if *role != "primary" && *role != "secondary" {
		log.Fatal("role must be primary or secondary")
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	r := replica.New(*role, strings.TrimRight(*secondary, "/"))
	if *role == "primary" {
		go r.Run(ctx)
	}
	server := &http.Server{Addr: *addr, Handler: r.Handler(), ReadHeaderTimeout: 5 * time.Second}
	go func() {
		<-ctx.Done()
		shutdown, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		server.Shutdown(shutdown)
	}()
	log.Printf("%s listening on http://%s (initial stock=10)", *role, *addr)
	if err := server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		log.Fatal(err)
	}
}
