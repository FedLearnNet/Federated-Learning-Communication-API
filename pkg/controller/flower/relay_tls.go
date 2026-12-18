package flower

import (
	"crypto/tls"
	"fmt"
)

// RelayTLS is how the controller reaches the relay's Flower port, by the same relay settings as the FL-Net relay
// client: TLS with a verified certificate in prod, an unverified self-signed one only in dev.
func RelayTLS(mode string, tlsMode string) (*tls.Config, error) {
	if mode == "" {
		mode = "prod"
	}
	if tlsMode == "" {
		tlsMode = "on"
		if mode == "dev" {
			tlsMode = "self-signed"
		}
	}
	if mode == "prod" && tlsMode != "on" {
		return nil, fmt.Errorf("invalid TLS mode %q for production mode", tlsMode)
	}
	switch tlsMode {
	case "off":
		return nil, nil
	case "self-signed":
		return &tls.Config{InsecureSkipVerify: true, MinVersion: tls.VersionTLS13}, nil //nolint:gosec // dev only
	case "on":
		return &tls.Config{MinVersion: tls.VersionTLS13}, nil
	default:
		return nil, fmt.Errorf("unsupported TLS mode %q", tlsMode)
	}
}
