// Package flower proxies Flower traffic from the clinics' controllers to the SuperLink of a Flower run on the
// platform. It is separate from the FL-Net relay: its own HTTPS port for the controllers, and its own API port for
// the Global Learning API, which registers the runs.
package flower

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"net/http"
	"sync"
	"time"

	shared "fc_controller/pkg/shared/flower"
)

// Route is where the requests of one Flower run go.
type Route struct {
	runID            string
	superlinkAddress string
	transport        *http.Transport
}

// RouteStore holds the routes of the running Flower runs by run id.
type RouteStore struct {
	mu     sync.RWMutex
	routes map[string]*Route
}

func NewRouteStore() *RouteStore {
	return &RouteStore{routes: make(map[string]*Route)}
}

// Put sets the route of a run. The SuperLink's certificate is checked against the run's CA and serverName.
func (s *RouteStore) Put(runID string, superlinkAddress string, caCertificate string, serverName string) error {
	if runID == "" || superlinkAddress == "" || caCertificate == "" || serverName == "" {
		return errors.New("runId, superlinkAddress, caCertificate and serverName are required")
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM([]byte(caCertificate)) {
		return errors.New("caCertificate is no PEM certificate")
	}
	transport := &http.Transport{
		TLSClientConfig:     &tls.Config{RootCAs: roots, ServerName: serverName, MinVersion: tls.VersionTLS12},
		DialContext:         shared.Dialer().DialContext,
		TLSHandshakeTimeout: shared.TLSHandshakeTimeout,
		MaxIdleConnsPerHost: 16,
		IdleConnTimeout:     90 * time.Second,
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if old, ok := s.routes[runID]; ok {
		old.transport.CloseIdleConnections()
	}
	s.routes[runID] = &Route{runID: runID, superlinkAddress: superlinkAddress, transport: transport}
	return nil
}

// Get returns the route of a run.
func (s *RouteStore) Get(runID string) (*Route, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	route, ok := s.routes[runID]
	return route, ok
}

// Remove drops the route of a run; removing an unknown run does nothing.
func (s *RouteStore) Remove(runID string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if route, ok := s.routes[runID]; ok {
		route.transport.CloseIdleConnections()
		delete(s.routes, runID)
	}
}
