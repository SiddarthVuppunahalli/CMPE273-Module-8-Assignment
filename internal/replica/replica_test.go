package replica

import (
	"context"
	"encoding/json"
	"inventorylab/internal/localhttp"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func call(t *testing.T, handler http.Handler, method, path, body string, status int) Inventory {
	t.Helper()
	w := httptest.NewRecorder()
	handler.ServeHTTP(w, httptest.NewRequest(method, path, strings.NewReader(body)))
	if w.Code != status {
		t.Fatalf("%s %s: got %d: %s", method, path, w.Code, w.Body.String())
	}
	var value Inventory
	if status == http.StatusOK {
		if err := json.Unmarshal(w.Body.Bytes(), &value); err != nil {
			t.Fatal(err)
		}
	}
	return value
}

func TestReplicationStaleReadAndConvergence(t *testing.T) {
	s := New("secondary", "")
	p := NewWithClient("primary", "http://secondary", &http.Client{Transport: localhttp.Transport{"secondary": s.Handler()}})
	h := p.Handler()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go p.Run(ctx)
	baseline := call(t, h, "PUT", "/inventory", `{"stock":10}`, 200)
	wait := func(want Inventory) {
		t.Helper()
		deadline := time.Now().Add(3 * time.Second)
		for time.Now().Before(deadline) {
			if call(t, s.Handler(), "GET", "/inventory", "", 200) == want {
				return
			}
			time.Sleep(10 * time.Millisecond)
		}
		t.Fatalf("secondary did not converge to %+v", want)
	}
	wait(baseline)
	call(t, h, "POST", "/replication/pause", "", 200)
	updated := call(t, h, "PUT", "/inventory", `{"stock":9}`, 200)
	time.Sleep(250 * time.Millisecond) // More than two delivery ticks: pause must hold.
	if got := call(t, h, "GET", "/inventory", "", 200); got != updated {
		t.Fatalf("primary=%+v", got)
	}
	if got := call(t, s.Handler(), "GET", "/inventory", "", 200); got != baseline {
		t.Fatalf("expected stale baseline, got %+v", got)
	}
	call(t, h, "POST", "/replication/resume", "", 200)
	wait(updated)
}

func TestFailedDeliveryRetainsOrderedQueue(t *testing.T) {
	s := New("secondary", "")
	unavailable := true
	handler := http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if unavailable {
			http.Error(w, "unavailable", 503)
			return
		}
		s.Handler().ServeHTTP(w, req)
	})
	p := NewWithClient("primary", "http://secondary", &http.Client{Transport: localhttp.Transport{"secondary": handler}})
	call(t, p.Handler(), "PUT", "/inventory", `{"stock":9}`, 200)
	last := call(t, p.Handler(), "PUT", "/inventory", `{"stock":8}`, 200)
	if err := p.deliver(context.Background()); err == nil {
		t.Fatal("expected failed delivery")
	}
	if len(p.queue) != 2 {
		t.Fatal("failed delivery lost queued writes")
	}
	unavailable = false
	for range 2 {
		if err := p.deliver(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
	if got := call(t, s.Handler(), "GET", "/inventory", "", 200); got != last {
		t.Fatalf("secondary=%+v", got)
	}
	call(t, s.Handler(), "POST", "/replication", `{"stock":9,"version":1}`, 200)
	if got := call(t, s.Handler(), "GET", "/inventory", "", 200); got != last {
		t.Fatal("old delivery overwrote latest value")
	}
}

func TestValidationAndRoleRestrictions(t *testing.T) {
	p, s := New("primary", "").Handler(), New("secondary", "").Handler()
	for _, body := range []string{`{}`, `null`, `{"stock":-1}`, `{"stock":1.5}`, `{"stock":9} {}`, `{"stock":9,"extra":1}`} {
		call(t, p, "PUT", "/inventory", body, 400)
	}
	call(t, s, "PUT", "/inventory", `{"stock":9}`, 405)
	call(t, p, "POST", "/replication", `{"stock":9,"version":1}`, 404)
	call(t, s, "POST", "/replication/pause", "", 404)
}
