package main

import (
	"encoding/json"
	"log/slog"
	"strings"
	"testing"
)

// captureLogs points the default slog logger at a buffer for the rest of the
// test and restores the previous logger afterwards.
func captureLogs(t *testing.T) *strings.Builder {
	t.Helper()
	var buf strings.Builder
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug})))
	t.Cleanup(func() { slog.SetDefault(prev) })
	return &buf
}

func TestParseConfig_Logging(t *testing.T) {
	cases := []struct {
		format, level string
		wantFormat    string
		wantLevel     slog.Level
	}{
		{"", "", logFormatText, slog.LevelInfo},
		{"text", "debug", logFormatText, slog.LevelDebug},
		{"json", "info", logFormatJSON, slog.LevelInfo},
		{"json", "warn", logFormatJSON, slog.LevelWarn},
		{"text", "error", logFormatText, slog.LevelError},
	}
	for _, tc := range cases {
		t.Run(tc.format+"/"+tc.level, func(t *testing.T) {
			t.Setenv("LOG_FORMAT", tc.format)
			t.Setenv("LOG_LEVEL", tc.level)

			cfg, err := parseConfig()

			if err != nil || cfg.logFormat != tc.wantFormat || cfg.logLevel != tc.wantLevel {
				t.Fatalf("parseConfig() = (%q, %v), %v; want (%q, %v), nil",
					cfg.logFormat, cfg.logLevel, err, tc.wantFormat, tc.wantLevel)
			}
		})
	}
}

func TestParseConfig_RejectsInvalidLogging(t *testing.T) {
	for _, tc := range []struct{ key, val string }{
		{"LOG_FORMAT", "xml"},
		{"LOG_FORMAT", "JSON"},
		{"LOG_LEVEL", "verbose"},
		{"LOG_LEVEL", "info+2"},
	} {
		t.Run(tc.key+"="+tc.val, func(t *testing.T) {
			t.Setenv(tc.key, tc.val)

			_, err := parseConfig()

			if err == nil || !strings.Contains(err.Error(), tc.key) {
				t.Fatalf("parseConfig() with %s=%q: err = %v, want an error naming %s", tc.key, tc.val, err, tc.key)
			}
		})
	}
}

func TestNewLogHandler(t *testing.T) {
	t.Run("json", func(t *testing.T) {
		var buf strings.Builder
		slog.New(newLogHandler(&buf, logFormatJSON, slog.LevelInfo)).Info("persist: replayed WAL", "through_seq", 7)

		var rec map[string]any
		if err := json.Unmarshal([]byte(buf.String()), &rec); err != nil {
			t.Fatalf("json output %q does not parse: %v", buf.String(), err)
		}
		if rec["msg"] != "persist: replayed WAL" || rec["through_seq"] != float64(7) || rec["level"] != "INFO" {
			t.Errorf("json record = %v", rec)
		}
	})
	t.Run("text drops records below the level", func(t *testing.T) {
		var buf strings.Builder
		logger := slog.New(newLogHandler(&buf, logFormatText, slog.LevelWarn))
		logger.Info("dropped")
		logger.Warn("kept", "k", "v")

		if out := buf.String(); strings.Contains(out, "dropped") || !strings.Contains(out, `msg=kept k=v`) {
			t.Errorf("text output = %q, want only the warn record", out)
		}
	})
}

// loadConfig installs the configured handler as the default logger, so the
// startup warnings it logs already use LOG_FORMAT.
func TestLoadConfig_InstallsDefaultLogger(t *testing.T) {
	prev := slog.Default()
	t.Cleanup(func() { slog.SetDefault(prev) })
	t.Setenv("LOG_FORMAT", "json")
	t.Setenv("LOG_LEVEL", "error")

	loadConfig()

	if slog.Default().Enabled(t.Context(), slog.LevelWarn) {
		t.Error("default logger enables warn with LOG_LEVEL=error")
	}
	if _, ok := slog.Default().Handler().(*slog.JSONHandler); !ok {
		t.Errorf("default handler = %T, want *slog.JSONHandler", slog.Default().Handler())
	}
}
