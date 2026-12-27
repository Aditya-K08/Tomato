package main

import (
	"strings"
	"testing"
)

func TestRejectUnsafeProductionSettings(t *testing.T) {
	for _, tc := range []struct{ key, value, want string }{
		{"DATABASE_URL", "", "DATABASE_URL"},
		{"REDIS_URL", "", "REDIS_URL"},
		{"ENABLE_EVAL_ACTORS", "true", "disable the evaluation hook"},
		{"PAYMENT_WEBHOOK_SECRET", "whsec_aiopen_r2_test", "private webhook secret"},
		{"JWT_SECRET", "local-evaluation-signing-key-replace-me", "JWT_SECRET"},
		{"JWT_SECRET", "short", "JWT_SECRET"},
		{"ADMIN_API_TOKEN", "short", "ADMIN_API_TOKEN"},
		{"ADMIN_API_TOKEN", strings.Repeat("j", 32), "distinct"},
		{"RATE_LIMIT_RPM", "0", "RATE_LIMIT_RPM"},
		{"MAX_TRACKING_STREAMS", "-1", "MAX_TRACKING_STREAMS"},
	} {
		t.Run(tc.key, func(t *testing.T) {
			t.Setenv("APP_ENV", "production")
			t.Setenv("DATABASE_URL", "invalid")
			t.Setenv("REDIS_URL", "invalid")
			t.Setenv("ENABLE_EVAL_ACTORS", "false")
			t.Setenv("PAYMENT_WEBHOOK_SECRET", strings.Repeat("w", 32))
			t.Setenv("JWT_SECRET", strings.Repeat("j", 32))
			t.Setenv("ADMIN_API_TOKEN", "")
			t.Setenv("RATE_LIMIT_RPM", "600")
			t.Setenv("MAX_TRACKING_STREAMS", "1000")
			t.Setenv(tc.key, tc.value)
			if err := run(); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("expected %q, got %v", tc.want, err)
			}
		})
	}
}
