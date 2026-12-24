package console

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"golang.org/x/crypto/bcrypt"
)

func testHash(t *testing.T) []byte {
	t.Helper()
	h, err := bcrypt.GenerateFromPassword([]byte("secret"), bcrypt.MinCost)
	require.NoError(t, err)
	return h
}

func setRequiredEnv(t *testing.T) []byte {
	t.Helper()
	h := testHash(t)
	t.Setenv("CONSOLE_METADATA_ADDRS", "meta-1:9000, meta-2:9000,")
	t.Setenv("CONSOLE_ADMIN_PASSWORD_HASH", string(h))
	return h
}

func TestConfig_Defaults(t *testing.T) {
	h := setRequiredEnv(t)

	cfg, err := LoadConfig()
	require.NoError(t, err)

	require.Equal(t, ":8080", cfg.HTTPAddr)
	require.Equal(t, []string{"meta-1:9000", "meta-2:9000"}, cfg.MetadataAddrs)
	require.Equal(t, h, cfg.AdminPasswordHash)
	require.Equal(t, 12*time.Hour, cfg.SessionTTL)
	require.Equal(t, 2*time.Second, cfg.PollInterval)
	require.Equal(t, int64(1<<30), cfg.MaxUploadBytes)
	require.False(t, cfg.CookieSecure)
}

func TestConfig_Overrides(t *testing.T) {
	setRequiredEnv(t)
	t.Setenv("CONSOLE_HTTP_ADDR", "127.0.0.1:9090")
	t.Setenv("CONSOLE_SESSION_TTL", "30m")
	t.Setenv("CONSOLE_POLL_INTERVAL", "500ms")
	t.Setenv("CONSOLE_MAX_UPLOAD_BYTES", "1024")
	t.Setenv("CONSOLE_COOKIE_SECURE", "true")

	cfg, err := LoadConfig()
	require.NoError(t, err)
	require.Equal(t, "127.0.0.1:9090", cfg.HTTPAddr)
	require.Equal(t, 30*time.Minute, cfg.SessionTTL)
	require.Equal(t, 500*time.Millisecond, cfg.PollInterval)
	require.Equal(t, int64(1024), cfg.MaxUploadBytes)
	require.True(t, cfg.CookieSecure)
}

func TestConfig_RejectsBadHash(t *testing.T) {
	setRequiredEnv(t)

	t.Setenv("CONSOLE_ADMIN_PASSWORD_HASH", "not-a-bcrypt-hash")
	_, err := LoadConfig()
	require.Error(t, err)

	t.Setenv("CONSOLE_ADMIN_PASSWORD_HASH", "")
	_, err = LoadConfig()
	require.Error(t, err)
}

func TestConfig_RequiresMetadataAddrs(t *testing.T) {
	setRequiredEnv(t)

	t.Setenv("CONSOLE_METADATA_ADDRS", "")
	_, err := LoadConfig()
	require.Error(t, err)

	t.Setenv("CONSOLE_METADATA_ADDRS", " , ,")
	_, err = LoadConfig()
	require.Error(t, err)
}

func TestConfig_RejectsBadValues(t *testing.T) {
	for _, tc := range []struct{ key, val string }{
		{"CONSOLE_SESSION_TTL", "0s"},
		{"CONSOLE_SESSION_TTL", "-1h"},
		{"CONSOLE_SESSION_TTL", "soon"},
		{"CONSOLE_POLL_INTERVAL", "0s"},
		{"CONSOLE_MAX_UPLOAD_BYTES", "0"},
		{"CONSOLE_MAX_UPLOAD_BYTES", "lots"},
		{"CONSOLE_COOKIE_SECURE", "maybe"},
	} {
		t.Run(tc.key+"="+tc.val, func(t *testing.T) {
			setRequiredEnv(t)
			t.Setenv(tc.key, tc.val)
			_, err := LoadConfig()
			require.Error(t, err)
		})
	}
}
