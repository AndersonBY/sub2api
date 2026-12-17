package config

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestAntigravityCompatFirstOutputTimeoutConfig(t *testing.T) {
	resetViperWithJWTSecret(t)
	cfg, err := Load()
	require.NoError(t, err)
	require.Zero(t, cfg.Gateway.AntigravityCompatFirstOutputTimeoutSeconds)
	t.Setenv("GATEWAY_ANTIGRAVITY_COMPAT_FIRST_OUTPUT_TIMEOUT_SECONDS", "60")
	cfg, err = Load()
	require.NoError(t, err)
	require.Equal(t, 60, cfg.Gateway.AntigravityCompatFirstOutputTimeoutSeconds)
	for _, seconds := range []int{-1, 4, 601} {
		cfg.Gateway.AntigravityCompatFirstOutputTimeoutSeconds = seconds
		require.ErrorContains(t, cfg.Validate(), "antigravity_compat_first_output_timeout_seconds")
	}
}
