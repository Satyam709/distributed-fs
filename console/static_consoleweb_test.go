//go:build consoleweb

package console

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestStaticFS_BuiltUIWithTag(t *testing.T) {
	h := NewServer(testConfig(t), nil, nil, StaticFS())
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/overview", nil))
	body, _ := io.ReadAll(rec.Body)
	if rec.Code != http.StatusOK || !strings.Contains(string(body), `<div id="root">`) {
		t.Fatalf("GET /overview: status %d, body %q; want the built index.html", rec.Code, body)
	}
}
