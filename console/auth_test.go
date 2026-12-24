package console

import (
	"encoding/base64"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"golang.org/x/crypto/bcrypt"
)

func login(t *testing.T, h http.Handler, password string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(http.MethodPost, "/api/login", strings.NewReader(`{"password":"`+password+`"}`))
	req.Header.Set("X-DFS-Console", "1")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

func sessionCookie(t *testing.T, rec *httptest.ResponseRecorder) *http.Cookie {
	t.Helper()
	for _, c := range rec.Result().Cookies() {
		if c.Name == sessionCookieName {
			return c
		}
	}
	t.Fatal("no session cookie")
	return nil
}

func TestAuth_LoginIssuesCookie(t *testing.T) {
	h := newTestServer(t, &fakeBackend{})

	rec := login(t, h, "secret")
	require.Equal(t, http.StatusNoContent, rec.Code)

	c := sessionCookie(t, rec)
	require.True(t, c.HttpOnly)
	require.Equal(t, http.SameSiteStrictMode, c.SameSite)
	require.Equal(t, "/", c.Path)
	require.False(t, c.Secure)
	require.NotContains(t, c.Value, "secret")

	rec = doAPI(t, h, http.MethodGet, "/api/session", c)
	require.Equal(t, http.StatusNoContent, rec.Code)
}

func TestAuth_CookieSecureWhenConfigured(t *testing.T) {
	cfg := testConfig(t)
	cfg.CookieSecure = true
	h := NewServer(cfg, &fakeBackend{}, nil, nil)

	rec := login(t, h, "secret")
	require.Equal(t, http.StatusNoContent, rec.Code)
	require.True(t, sessionCookie(t, rec).Secure)
}

func TestAuth_WrongPassword401(t *testing.T) {
	h := newTestServer(t, &fakeBackend{})

	start := time.Now()
	rec := login(t, h, "wrong")
	require.Equal(t, http.StatusUnauthorized, rec.Code)
	require.GreaterOrEqual(t, time.Since(start), 500*time.Millisecond)
	require.JSONEq(t, `{"error":"unauthorized"}`, rec.Body.String())
	require.Empty(t, rec.Result().Cookies())
}

func TestAuth_MissingCookie401(t *testing.T) {
	h := newTestServer(t, &fakeBackend{})

	for _, path := range []string{"/api/session", "/api/cluster", "/api/repairs", "/api/files", "/api/files/f1/layout"} {
		rec := doAPI(t, h, http.MethodGet, path, nil)
		require.Equal(t, http.StatusUnauthorized, rec.Code, path)
		require.JSONEq(t, `{"error":"unauthorized"}`, rec.Body.String(), path)
	}
}

func TestAuth_ForgedCookie401(t *testing.T) {
	h := newTestServer(t, &fakeBackend{})
	c := sessionCookie(t, login(t, h, "secret"))

	expPart, macPart, ok := strings.Cut(c.Value, ".")
	require.True(t, ok)
	mac, err := base64.RawURLEncoding.DecodeString(macPart)
	require.NoError(t, err)
	mac[0] ^= 0x01
	forged := *c
	forged.Value = expPart + "." + base64.RawURLEncoding.EncodeToString(mac)

	rec := doAPI(t, h, http.MethodGet, "/api/session", &forged)
	require.Equal(t, http.StatusUnauthorized, rec.Code)

	// A later expiry with the old MAC is also rejected.
	forged.Value = base64.RawURLEncoding.EncodeToString([]byte("99999999999")) + "." + macPart
	rec = doAPI(t, h, http.MethodGet, "/api/session", &forged)
	require.Equal(t, http.StatusUnauthorized, rec.Code)

	for _, junk := range []string{"", ".", "abc", "a.b.c", "!!!.???"} {
		forged.Value = junk
		rec = doAPI(t, h, http.MethodGet, "/api/session", &forged)
		require.Equal(t, http.StatusUnauthorized, rec.Code, junk)
	}
}

func TestAuth_ExpiredCookie401(t *testing.T) {
	now := time.Unix(1_700_000_000, 0)
	s := NewSessions(time.Hour, func() time.Time { return now })
	c := s.Issue()

	req := httptest.NewRequest(http.MethodGet, "/api/session", nil)
	req.AddCookie(&c)
	require.True(t, s.Valid(req))

	now = now.Add(time.Hour - time.Second)
	require.True(t, s.Valid(req))

	now = now.Add(2 * time.Second)
	require.False(t, s.Valid(req))
}

func TestAuth_SessionsFromOtherProcessRejected(t *testing.T) {
	a := NewSessions(time.Hour, time.Now)
	b := NewSessions(time.Hour, time.Now)
	c := a.Issue()
	req := httptest.NewRequest(http.MethodGet, "/", nil)
	req.AddCookie(&c)
	require.True(t, a.Valid(req))
	require.False(t, b.Valid(req))
}

func TestAuth_MutationWithoutHeader403(t *testing.T) {
	fb := &fakeBackend{}
	h := newTestServer(t, fb)
	c := sessionCookie(t, login(t, h, "secret"))

	for _, path := range []string{"/api/logout", "/api/nodes/n1/drain"} {
		req := httptest.NewRequest(http.MethodPost, path, nil)
		req.AddCookie(c)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		require.Equal(t, http.StatusForbidden, rec.Code, path)
	}
	require.Empty(t, fb.drained)

	req := httptest.NewRequest(http.MethodPost, "/api/login", strings.NewReader(`{"password":"secret"}`))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	require.Equal(t, http.StatusForbidden, rec.Code)
	require.Empty(t, rec.Result().Cookies())
}

func TestAuth_LogoutClearsCookie(t *testing.T) {
	h := newTestServer(t, &fakeBackend{})
	c := sessionCookie(t, login(t, h, "secret"))

	rec := doAPI(t, h, http.MethodPost, "/api/logout", c)
	require.Equal(t, http.StatusNoContent, rec.Code)
	cleared := sessionCookie(t, rec)
	require.Empty(t, cleared.Value)
	require.Less(t, cleared.MaxAge, 0)
	require.Equal(t, "/", cleared.Path)
	require.True(t, cleared.HttpOnly)
}

func TestHashPassword_RoundTrip(t *testing.T) {
	h, err := HashPassword("correct horse")
	require.NoError(t, err)

	cost, err := bcrypt.Cost(h)
	require.NoError(t, err)
	require.Equal(t, 12, cost)
	require.NoError(t, bcrypt.CompareHashAndPassword(h, []byte("correct horse")))

	_, err = HashPassword("")
	require.Error(t, err)
}
