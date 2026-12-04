// Package console is the DFS web management console: an HTTP server that
// serves a JSON API over the metadata service and an embedded single-page UI.
package console

import (
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"golang.org/x/crypto/bcrypt"
)

// Environment variables read by LoadConfig.
const (
	envHTTPAddr          = "CONSOLE_HTTP_ADDR"
	envMetadataAddrs     = "CONSOLE_METADATA_ADDRS"
	envAdminPasswordHash = "CONSOLE_ADMIN_PASSWORD_HASH"
	envSessionTTL        = "CONSOLE_SESSION_TTL"
	envPollInterval      = "CONSOLE_POLL_INTERVAL"
	envMaxUploadBytes    = "CONSOLE_MAX_UPLOAD_BYTES"
	envCookieSecure      = "CONSOLE_COOKIE_SECURE"
)

// Defaults for the optional settings.
const (
	DefaultHTTPAddr       = ":8080"
	DefaultSessionTTL     = 12 * time.Hour
	DefaultPollInterval   = 2 * time.Second
	DefaultMaxUploadBytes = int64(1 << 30) // 1 GiB
)

// Config is the console's configuration.
type Config struct {
	HTTPAddr          string
	MetadataAddrs     []string
	AdminPasswordHash []byte // bcrypt hash of the admin password
	SessionTTL        time.Duration
	PollInterval      time.Duration
	MaxUploadBytes    int64
	CookieSecure      bool // mark the session cookie Secure (behind TLS)
}

// LoadConfig reads the configuration from the environment, applies the
// defaults and validates the result.
func LoadConfig() (Config, error) {
	cfg := Config{
		HTTPAddr:          DefaultHTTPAddr,
		MetadataAddrs:     splitAddrs(os.Getenv(envMetadataAddrs)),
		AdminPasswordHash: []byte(strings.TrimSpace(os.Getenv(envAdminPasswordHash))),
		SessionTTL:        DefaultSessionTTL,
		PollInterval:      DefaultPollInterval,
		MaxUploadBytes:    DefaultMaxUploadBytes,
	}
	if v := os.Getenv(envHTTPAddr); v != "" {
		cfg.HTTPAddr = v
	}
	var err error
	if v := os.Getenv(envSessionTTL); v != "" {
		if cfg.SessionTTL, err = time.ParseDuration(v); err != nil {
			return Config{}, fmt.Errorf("console: %s: %w", envSessionTTL, err)
		}
	}
	if v := os.Getenv(envPollInterval); v != "" {
		if cfg.PollInterval, err = time.ParseDuration(v); err != nil {
			return Config{}, fmt.Errorf("console: %s: %w", envPollInterval, err)
		}
	}
	if v := os.Getenv(envMaxUploadBytes); v != "" {
		if cfg.MaxUploadBytes, err = strconv.ParseInt(v, 10, 64); err != nil {
			return Config{}, fmt.Errorf("console: %s: %w", envMaxUploadBytes, err)
		}
	}
	if v := os.Getenv(envCookieSecure); v != "" {
		if cfg.CookieSecure, err = strconv.ParseBool(v); err != nil {
			return Config{}, fmt.Errorf("console: %s: %w", envCookieSecure, err)
		}
	}
	if err := cfg.Validate(); err != nil {
		return Config{}, err
	}
	return cfg, nil
}

// Validate reports the first setting that is missing or out of range.
func (c Config) Validate() error {
	if len(c.MetadataAddrs) == 0 {
		return fmt.Errorf("console: %s is required", envMetadataAddrs)
	}
	if len(c.AdminPasswordHash) == 0 {
		return fmt.Errorf("console: %s is required", envAdminPasswordHash)
	}
	if _, err := bcrypt.Cost(c.AdminPasswordHash); err != nil {
		return fmt.Errorf("console: %s is not a valid bcrypt hash: %w", envAdminPasswordHash, err)
	}
	if c.SessionTTL <= 0 {
		return fmt.Errorf("console: %s must be > 0, got %s", envSessionTTL, c.SessionTTL)
	}
	if c.PollInterval <= 0 {
		return fmt.Errorf("console: %s must be > 0, got %s", envPollInterval, c.PollInterval)
	}
	if c.MaxUploadBytes <= 0 {
		return errors.New("console: " + envMaxUploadBytes + " must be > 0")
	}
	return nil
}

// splitAddrs splits a comma-separated list, dropping blank entries.
func splitAddrs(s string) []string {
	var out []string
	for _, a := range strings.Split(s, ",") {
		if a = strings.TrimSpace(a); a != "" {
			out = append(out, a)
		}
	}
	return out
}
