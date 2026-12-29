// Package flower holds what the controller's and the relay's Flower proxies share.
package flower

import (
	"net"
	"net/http"
	"strings"
	"time"
)

// Timeouts of the Flower proxies. Requests themselves have none: a model may take long to stream.
const (
	// DialTimeout bounds connecting to the next hop (the relay, the SuperLink).
	DialTimeout = 10 * time.Second
	// TLSHandshakeTimeout bounds the TLS handshake with the next hop.
	TLSHandshakeTimeout = 10 * time.Second
	// IdleTimeout closes a kept-alive connection with no request for this long.
	IdleTimeout = 2 * time.Minute
)

// Dialer connects to the next hop within DialTimeout.
func Dialer() *net.Dialer {
	return &net.Dialer{Timeout: DialTimeout, KeepAlive: 30 * time.Second}
}

// RunIDHeader names the Flower run a request belongs to, between the controller and the relay. Only for routing:
// the run's SuperLink authenticates the SuperNode itself.
const RunIDHeader = "X-FLNet-Run-Id"

// FleetPathPrefix is the path of Flower's Fleet API, the only one a SuperNode uses. Everything else, for instance the
// Control API under /v1/control/, is refused.
const FleetPathPrefix = "/v1/fleet/"

// IsFleetRequest reports whether a request may pass the proxy.
func IsFleetRequest(r *http.Request) bool {
	return strings.HasPrefix(r.URL.Path, FleetPathPrefix) && !strings.Contains(r.URL.Path, "..")
}
