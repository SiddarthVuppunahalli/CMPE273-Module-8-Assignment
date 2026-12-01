// Package localhttp routes HTTP requests directly to handlers for socket-free verification.
package localhttp

import (
	"fmt"
	"net/http"
	"net/http/httptest"
)

type Transport map[string]http.Handler

func (t Transport) RoundTrip(req *http.Request) (*http.Response, error) {
	handler, ok := t[req.URL.Host]
	if !ok {
		return nil, fmt.Errorf("unknown local host %q", req.URL.Host)
	}
	if err := req.Context().Err(); err != nil {
		return nil, err
	}
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, req)
	return recorder.Result(), nil
}
