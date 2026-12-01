// Client reads either replica and runs the lab's repeatable demonstration.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"time"

	"inventorylab/internal/localhttp"
	"inventorylab/internal/replica"
)

var client = &http.Client{Timeout: 3 * time.Second}

func request(method, url string, body any) (replica.Inventory, error) {
	var value replica.Inventory
	data, err := json.Marshal(body)
	if err != nil {
		return value, err
	}
	req, err := http.NewRequest(method, url, bytes.NewReader(data))
	if err != nil {
		return value, err
	}
	req.Header.Set("Content-Type", "application/json")
	res, err := client.Do(req)
	if err != nil {
		return value, err
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		message, _ := io.ReadAll(io.LimitReader(res.Body, 1024))
		return value, fmt.Errorf("%s: %s", res.Status, strings.TrimSpace(string(message)))
	}
	err = json.NewDecoder(res.Body).Decode(&value)
	return value, err
}

func waitFor(url string, want replica.Inventory) error {
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		got, err := request(http.MethodGet, url+"/inventory", nil)
		if err != nil {
			return err
		}
		if got == want {
			return nil
		}
		time.Sleep(50 * time.Millisecond)
	}
	return fmt.Errorf("timed out waiting for %+v at %s", want, url)
}

func show(label, primary, secondary string, wantP, wantS replica.Inventory) error {
	p, err := request(http.MethodGet, primary+"/inventory", nil)
	if err != nil {
		return err
	}
	s, err := request(http.MethodGet, secondary+"/inventory", nil)
	if err != nil {
		return err
	}
	if p != wantP || s != wantS {
		return fmt.Errorf("%s: unexpected values: primary=%+v secondary=%+v", label, p, s)
	}
	fmt.Printf("%s: primary stock=%d version=%d | secondary stock=%d version=%d [PASS]\n", label, p.Stock, p.Version, s.Stock, s.Version)
	return nil
}

func demo(primary, secondary string) error {
	if _, err := request(http.MethodPost, primary+"/replication/resume", nil); err != nil {
		return err
	}
	baseline, err := request(http.MethodPut, primary+"/inventory", map[string]int{"stock": 10})
	if err != nil {
		return err
	}
	if err := waitFor(secondary, baseline); err != nil {
		return err
	}
	if err := show("1. Replication complete", primary, secondary, baseline, baseline); err != nil {
		return err
	}
	if _, err := request(http.MethodPost, primary+"/replication/pause", nil); err != nil {
		return err
	}
	// Always attempt to resume if a later assertion fails.
	defer request(http.MethodPost, primary+"/replication/resume", nil)
	updated, err := request(http.MethodPut, primary+"/inventory", map[string]int{"stock": 9})
	if err != nil {
		return err
	}
	if err := show("2. Replication paused; stale read", primary, secondary, updated, baseline); err != nil {
		return err
	}
	if _, err := request(http.MethodPost, primary+"/replication/resume", nil); err != nil {
		return err
	}
	if err := waitFor(secondary, updated); err != nil {
		return err
	}
	return show("3. Replication resumed; converged", primary, secondary, updated, updated)
}

func run() error {
	command := flag.String("command", "read", "read, write, pause, resume, or demo")
	url := flag.String("url", "http://127.0.0.1:8080", "target replica URL")
	secondary := flag.String("secondary", "http://127.0.0.1:8081", "secondary URL for demo")
	stock := flag.Int("stock", 10, "stock for write")
	inProcess := flag.Bool("in-process", false, "verify demo using the same handlers without TCP sockets")
	flag.Parse()
	if *inProcess {
		if *command != "demo" {
			return fmt.Errorf("-in-process requires -command demo")
		}
		transport := localhttp.Transport{}
		client = &http.Client{Transport: transport, Timeout: 3 * time.Second}
		p := replica.NewWithClient("primary", "http://secondary", client)
		s := replica.New("secondary", "")
		transport["primary"], transport["secondary"] = p.Handler(), s.Handler()
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		go p.Run(ctx)
		fmt.Println("Socket-free verification: same HTTP handlers and replication worker, in one process.")
		return demo("http://primary", "http://secondary")
	}
	base := strings.TrimRight(*url, "/")
	if *command == "demo" {
		return demo(base, strings.TrimRight(*secondary, "/"))
	}
	method, path := http.MethodGet, "/inventory"
	var body any
	switch *command {
	case "read":
	case "write":
		method, body = http.MethodPut, map[string]int{"stock": *stock}
	case "pause", "resume":
		method, path = http.MethodPost, "/replication/"+*command
	default:
		return fmt.Errorf("unknown command %q", *command)
	}
	value, err := request(method, base+path, body)
	if err != nil {
		return err
	}
	if *command == "pause" || *command == "resume" {
		fmt.Printf("Replication %s succeeded\n", *command)
	} else {
		fmt.Printf("%s stock=%d version=%d\n", base, value.Stock, value.Version)
	}
	return nil
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "ERROR:", err)
		os.Exit(1)
	}
}
