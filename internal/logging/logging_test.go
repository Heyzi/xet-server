package logging

import (
	"testing"

	"go.uber.org/zap/zapcore"
)

func TestResolveLevel(t *testing.T) {
	cases := []struct {
		level string
		debug string
		want  zapcore.Level
	}{
		{"", "", zapcore.InfoLevel},
		{"debug", "", zapcore.DebugLevel},
		{"WARN", "", zapcore.WarnLevel},
		{"warning", "", zapcore.WarnLevel},
		{"error", "", zapcore.ErrorLevel},
		{"error", "1", zapcore.DebugLevel},
		{"unknown", "", zapcore.InfoLevel},
	}
	for _, tc := range cases {
		if got := resolveLevel(tc.level, tc.debug); got != tc.want {
			t.Errorf("resolveLevel(%q, %q) = %v, want %v", tc.level, tc.debug, got, tc.want)
		}
	}
}
