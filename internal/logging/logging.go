// Package logging initializes Uber's zap logger and installs it as the
// process-wide default for both log/slog (via zapslog) and the standard
// log package.
package logging

import (
	"log/slog"
	"os"
	"strings"

	"go.uber.org/zap"
	"go.uber.org/zap/exp/zapslog"
	"go.uber.org/zap/zapcore"
)

// Setup configures zap from environment variables and installs it as the
// default slog and stdlib log backend.
//
// Supported env vars:
//   - LOG_LEVEL: debug, info, warn, error (defaults to info)
//   - DEBUG: if non-empty, forces debug level
//   - LOG_FORMAT: json (default) or console
//
// Call the returned cleanup function on graceful shutdown to flush buffered logs.
func Setup() (func(), error) {
	level := resolveLevel(os.Getenv("LOG_LEVEL"), os.Getenv("DEBUG"))
	format := strings.ToLower(strings.TrimSpace(os.Getenv("LOG_FORMAT")))

	var cfg zap.Config
	if format == "console" || format == "text" {
		cfg = zap.NewDevelopmentConfig()
		cfg.EncoderConfig.EncodeLevel = zapcore.CapitalColorLevelEncoder
	} else {
		cfg = zap.NewProductionConfig()
		cfg.EncoderConfig.TimeKey = "time"
		cfg.EncoderConfig.EncodeTime = zapcore.ISO8601TimeEncoder
	}
	cfg.Level = zap.NewAtomicLevelAt(level)
	cfg.DisableCaller = true
	cfg.DisableStacktrace = level > zapcore.DebugLevel

	logger, err := cfg.Build()
	if err != nil {
		return func() {}, err
	}

	slog.SetDefault(slog.New(zapslog.NewHandler(logger.Core(), zapslog.WithCaller(true))))
	undoStdLog := zap.RedirectStdLog(logger)
	return func() {
		undoStdLog()
		_ = logger.Sync()
	}, nil
}

func resolveLevel(logLevel, debugEnv string) zapcore.Level {
	if debugEnv != "" {
		return zapcore.DebugLevel
	}
	switch strings.ToLower(strings.TrimSpace(logLevel)) {
	case "debug":
		return zapcore.DebugLevel
	case "warn", "warning":
		return zapcore.WarnLevel
	case "error":
		return zapcore.ErrorLevel
	default:
		return zapcore.InfoLevel
	}
}
