package flower

import (
	"context"
	"net/http"
)

type routeKey struct{}

func withRoute(ctx context.Context, route *Route) context.Context {
	return context.WithValue(ctx, routeKey{}, route)
}

// routeTransport sends each request with the transport of its run, which trusts only that run's CA.
type routeTransport struct{}

func (routeTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	return r.Context().Value(routeKey{}).(*Route).transport.RoundTrip(r)
}
