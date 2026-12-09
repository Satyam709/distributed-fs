package console

import (
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"net/http"
	"strconv"
	"strings"
	"time"

	"golang.org/x/crypto/bcrypt"
)

const (
	sessionCookieName = "dfs_session"

	// PasswordHashCost is the bcrypt cost used by HashPassword.
	PasswordHashCost = 12
)

var b64 = base64.RawURLEncoding

// Sessions issues and checks stateless session cookies. A cookie's value is
// base64url(expiryUnix) + "." + base64url(HMAC-SHA256(key, expiryUnix)), so
// it carries no password material. The key is random per process: a
// restart invalidates every session.
type Sessions struct {
	key []byte
	ttl time.Duration
	now func() time.Time
}

// NewSessions returns Sessions with a fresh random key. now is the clock;
// nil means time.Now.
func NewSessions(ttl time.Duration, now func() time.Time) *Sessions {
	if now == nil {
		now = time.Now
	}
	key := make([]byte, 32)
	if _, err := rand.Read(key); err != nil {
		panic("console: crypto/rand failed: " + err.Error())
	}
	return &Sessions{key: key, ttl: ttl, now: now}
}

func (s *Sessions) mac(expiry []byte) []byte {
	m := hmac.New(sha256.New, s.key)
	m.Write(expiry)
	return m.Sum(nil)
}

// Issue returns a new session cookie that expires after the TTL. The caller
// sets Secure when the console is behind TLS.
func (s *Sessions) Issue() http.Cookie {
	exp := s.now().Add(s.ttl)
	expiry := []byte(strconv.FormatInt(exp.Unix(), 10))
	return http.Cookie{
		Name:     sessionCookieName,
		Value:    b64.EncodeToString(expiry) + "." + b64.EncodeToString(s.mac(expiry)),
		Path:     "/",
		Expires:  exp,
		MaxAge:   int(s.ttl.Seconds()),
		HttpOnly: true,
		SameSite: http.SameSiteStrictMode,
	}
}

// Valid reports whether r carries an unexpired session cookie signed by s.
func (s *Sessions) Valid(r *http.Request) bool {
	c, err := r.Cookie(sessionCookieName)
	if err != nil {
		return false
	}
	expPart, macPart, ok := strings.Cut(c.Value, ".")
	if !ok {
		return false
	}
	expiry, err := b64.DecodeString(expPart)
	if err != nil {
		return false
	}
	mac, err := b64.DecodeString(macPart)
	if err != nil {
		return false
	}
	if !hmac.Equal(mac, s.mac(expiry)) {
		return false
	}
	exp, err := strconv.ParseInt(string(expiry), 10, 64)
	if err != nil {
		return false
	}
	return s.now().Unix() < exp
}

// clearedCookie returns a cookie that makes the browser drop the session.
func clearedCookie(secure bool) *http.Cookie {
	return &http.Cookie{
		Name:     sessionCookieName,
		Value:    "",
		Path:     "/",
		MaxAge:   -1,
		HttpOnly: true,
		Secure:   secure,
		SameSite: http.SameSiteStrictMode,
	}
}

// HashPassword returns the bcrypt hash of password at PasswordHashCost.
func HashPassword(password string) ([]byte, error) {
	if password == "" {
		return nil, errors.New("console: password is empty")
	}
	return bcrypt.GenerateFromPassword([]byte(password), PasswordHashCost)
}
