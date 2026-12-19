package mattermost

import "context"

// CallsRingingEnabled reads the installed Calls plugin's client configuration.
// A missing/false flag isn't permission to ring, and redirects are not proof.
func CallsRingingEnabled(ctx context.Context, serverURL, token string) (bool, error) {
	var cfg struct{ EnableRinging bool }
	err := doGetWithRedirectPolicy(ctx, serverURL, token, "/plugins/com.mattermost.calls/config", &cfg, true)
	return cfg.EnableRinging, err
}
