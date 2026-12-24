//go:build !consoleweb

package console

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestStaticFS_PlaceholderWithoutTag(t *testing.T) {
	h := NewServer(testConfig(t), nil, nil, StaticFS())
	for _, path := range []string{"/", "/overview"} {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))
		if rec.Code != http.StatusOK {
			t.Fatalf("GET %s: status %d, want 200", path, rec.Code)
		}
		body, _ := io.ReadAll(rec.Body)
		if !strings.Contains(string(body), "UI not built: run make build-console") {
			t.Fatalf("GET %s: body %q lacks the placeholder text", path, body)
		}
	}
}
