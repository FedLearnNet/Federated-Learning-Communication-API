// Package flower lets a clinic's Flower SuperNode reach the platform's SuperLink through the relay. It is separate
// from the FL-Net controller: the Local Learning API registers a Flower run on the Flower API's own port, and the run
// gets a TLS listener of its own, whose port tells which run a request belongs to.
package flower

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"fmt"
	"math/big"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"sync"
	"time"

	shared "fc_controller/pkg/shared/flower"
	"fc_controller/pkg/shared/logger"
)

const FLOWER = "FLOWER"

// certificateValidity covers any training; the certificate is dropped with its run.
const certificateValidity = 30 * 24 * time.Hour

// Run is one registered Flower run: its listener and the certificate the SuperNode trusts.
type Run struct {
	ID          string
	Host        string
	Port        int
	Certificate string
	server      *http.Server
	listener    net.Listener
}

// Runs holds the registered Flower runs and opens their listeners.
type Runs struct {
	mu           sync.Mutex
	runs         map[string]*Run
	minPort      int
	maxPort      int
	relayAddress string
	relayTLS     *tls.Config
	relayScheme  string
}

// NewRuns creates the registry. Every run passes its requests on to relayAddress (host:port), the relay's Flower
// address from the controller's own configuration: whoever registers a run cannot send its traffic elsewhere. Ports for
// the runs come from minPort..maxPort; relayTLS is how the relay is reached (nil without TLS).
func NewRuns(relayAddress string, minPort int, maxPort int, relayTLS *tls.Config) *Runs {
	scheme := "https"
	if relayTLS == nil {
		scheme = "http"
	}
	return &Runs{runs: make(map[string]*Run), relayAddress: relayAddress, minPort: minPort, maxPort: maxPort,
		relayTLS: relayTLS, relayScheme: scheme}
}

// Open registers a run, or returns it when it is registered already. hostname is the name the tool reaches this
// controller by, and the run's certificate is issued for it; empty means this host's name, in a container its short
// id, which Docker's DNS resolves on every network the controller joins.
func (r *Runs) Open(runID string, hostname string) (*Run, error) {
	if runID == "" {
		return nil, errors.New("runId is required")
	}
	if hostname == "" {
		name, err := os.Hostname()
		if err != nil {
			return nil, fmt.Errorf("no hostname given and none found: %w", err)
		}
		hostname = name
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if run, ok := r.runs[runID]; ok {
		return run, nil
	}
	certPEM, cert, err := selfSignedCertificate(hostname)
	if err != nil {
		return nil, err
	}
	listener, port, err := r.listen()
	if err != nil {
		return nil, err
	}
	run := &Run{ID: runID, Host: hostname, Port: port, Certificate: certPEM, listener: listener}
	run.server = &http.Server{
		Handler:           r.proxy(runID),
		TLSConfig:         &tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS12},
		ReadHeaderTimeout: 30 * time.Second,
		IdleTimeout:       shared.IdleTimeout,
	}
	go func() {
		if err := run.server.ServeTLS(listener, "", ""); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Error(FLOWER, runID, "Flower listener stopped: %v", err)
		}
	}()
	r.runs[runID] = run
	logger.Info(FLOWER, runID, "Flower run listening on port %d, relayed to %s", port, r.relayAddress)
	return run, nil
}

// Close removes a run and closes its listener; closing an unknown run does nothing.
func (r *Runs) Close(runID string) {
	r.mu.Lock()
	run, ok := r.runs[runID]
	delete(r.runs, runID)
	r.mu.Unlock()
	if ok {
		_ = run.server.Close()
		// The server knows the listener only once it serves; closing it here frees the port in any case.
		_ = run.listener.Close()
		logger.Info(FLOWER, runID, "Flower run closed")
	}
}

// CloseAll closes every run.
func (r *Runs) CloseAll() {
	r.mu.Lock()
	ids := make([]string, 0, len(r.runs))
	for id := range r.runs {
		ids = append(ids, id)
	}
	r.mu.Unlock()
	for _, id := range ids {
		r.Close(id)
	}
}

// listen opens the first free port of the range; the caller holds the lock.
func (r *Runs) listen() (net.Listener, int, error) {
	used := make(map[int]bool, len(r.runs))
	for _, run := range r.runs {
		used[run.Port] = true
	}
	for port := r.minPort; port <= r.maxPort; port++ {
		if used[port] {
			continue
		}
		listener, err := net.Listen("tcp", fmt.Sprintf(":%d", port))
		if err == nil {
			return listener, port, nil
		}
	}
	return nil, 0, fmt.Errorf("no free port for a Flower run in %d-%d", r.minPort, r.maxPort)
}

// proxy passes the run's Fleet API requests on to the relay, named by the run id header.
func (r *Runs) proxy(runID string) http.Handler {
	target := &url.URL{Scheme: r.relayScheme, Host: r.relayAddress}
	transport := &http.Transport{
		TLSClientConfig:     r.relayTLS,
		DialContext:         shared.Dialer().DialContext,
		TLSHandshakeTimeout: shared.TLSHandshakeTimeout,
		MaxIdleConnsPerHost: 16,
		IdleConnTimeout:     90 * time.Second,
	}
	reverse := &httputil.ReverseProxy{
		Rewrite: func(p *httputil.ProxyRequest) {
			p.SetURL(target)
			// Rewrite already drops X-Forwarded-For.
			p.Out.Header.Set(shared.RunIDHeader, runID)
		},
		Transport: transport,
		// Streams the models through, whatever their size.
		FlushInterval: -1,
		ErrorHandler: func(w http.ResponseWriter, _ *http.Request, err error) {
			logger.Warn(FLOWER, runID, "Relay not reachable: %v", err)
			http.Error(w, "the relay is not reachable", http.StatusBadGateway)
		},
	}
	return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if !shared.IsFleetRequest(req) {
			http.Error(w, "only Flower's Fleet API is relayed", http.StatusForbidden)
			return
		}
		reverse.ServeHTTP(w, req)
	})
}

// selfSignedCertificate creates a key and a certificate for hostname; the PEM certificate is what the SuperNode
// trusts.
func selfSignedCertificate(hostname string) (string, tls.Certificate, error) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return "", tls.Certificate{}, err
	}
	serial, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 127))
	if err != nil {
		return "", tls.Certificate{}, err
	}
	now := time.Now()
	template := &x509.Certificate{
		SerialNumber:          serial,
		Subject:               pkix.Name{CommonName: hostname},
		NotBefore:             now.Add(-time.Hour),
		NotAfter:              now.Add(certificateValidity),
		KeyUsage:              x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	if ip := net.ParseIP(hostname); ip != nil {
		template.IPAddresses = []net.IP{ip}
	} else {
		template.DNSNames = []string{hostname}
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	if err != nil {
		return "", tls.Certificate{}, err
	}
	certPEM := string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}))
	return certPEM, tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key}, nil
}
