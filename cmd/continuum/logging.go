package main

import (
	"fmt"
	"io"
	"log/slog"
	"os"
)

// Log output formats accepted by LOG_FORMAT.
const (
	logFormatText = "text"
	logFormatJSON = "json"
)

// parseLogFormat parses LOG_FORMAT. Empty means text.
func parseLogFormat(v string) (string, error) {
	switch v {
	case "", logFormatText:
		return logFormatText, nil
	case logFormatJSON:
		return logFormatJSON, nil
	}
	return "", fmt.Errorf("LOG_FORMAT=%q: want text or json", v)
}

// parseLogLevel parses LOG_LEVEL. Empty means info. Only the four named
// levels are accepted, so a typo cannot silently change what is logged.
func parseLogLevel(v string) (slog.Level, error) {
	switch v {
	case "debug":
		return slog.LevelDebug, nil
	case "", "info":
		return slog.LevelInfo, nil
	case "warn":
		return slog.LevelWarn, nil
	case "error":
		return slog.LevelError, nil
	}
	return 0, fmt.Errorf("LOG_LEVEL=%q: want debug, info, warn or error", v)
}

// newLogHandler builds the handler the node logs through: text or JSON to w,
// dropping records below level.
func newLogHandler(w io.Writer, format string, level slog.Level) slog.Handler {
	opts := &slog.HandlerOptions{Level: level}
	if format == logFormatJSON {
		return slog.NewJSONHandler(w, opts)
	}
	return slog.NewTextHandler(w, opts)
}

// fatal logs msg at error level and exits with status 1. It replaces
// log.Fatalf for startup failures the node cannot run past.
func fatal(msg string, args ...any) {
	slog.Error(msg, args...)
	os.Exit(1)
}
