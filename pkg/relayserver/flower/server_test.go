package flower

import (
	"bytes"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"io"
	"math/big"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	controller "fc_controller/pkg/controller/flower"
	shared "fc_controller/pkg/shared/flower"
)

// superlink is a fake SuperLink with a certificate for "superlink" signed by its own run CA.
type superlink struct {
	server *httptest.Server
	caPEM  string
	got    chan *http.Request
	bodies chan []byte
}

func newSuperlink(t *testing.T) *superlink {
	t.Helper()
	caKey, _ := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	caTemplate := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "run CA"},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTemplate, caTemplate, &caKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	ca, _ := x509.ParseCertificate(caDER)
	leafKey, _ := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	leafTemplate := &x509.Certificate{
		SerialNumber: big.NewInt(2), Subject: pkix.Name{CommonName: "superlink"}, DNSNames: []string{"superlink"},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}, KeyUsage: x509.KeyUsageDigitalSignature,
	}
	leafDER, err := x509.CreateCertificate(rand.Reader, leafTemplate, ca, &leafKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	s := &superlink{got: make(chan *http.Request, 10), bodies: make(chan []byte, 10)}
	s.server = httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		s.got <- r
		s.bodies <- body
		w.Header().Set("Content-Type", "application/protobuf")
		_, _ = w.Write(append([]byte("answer:"), body...))
	}))
	s.server.TLS = &tls.Config{Certificates: []tls.Certificate{{Certificate: [][]byte{leafDER}, PrivateKey: leafKey}}}
	s.server.StartTLS()
	t.Cleanup(s.server.Close)
	s.caPEM = string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER}))
	return s
}

// chain starts a relay routing run-1 to the SuperLink and a controller listener for run-1; it returns the client
// a SuperNode would use and the listener's URL.
func chain(t *testing.T, link *superlink) (*http.Client, string, *RouteStore) {
	t.Helper()
	routes := NewRouteStore()
	if err := routes.Put("run-1", strings.TrimPrefix(link.server.URL, "https://"), link.caPEM, "superlink"); err != nil {
		t.Fatal(err)
	}
	relay := httptest.NewTLSServer(NewServer(routes, nil).proxyHandler())
	t.Cleanup(relay.Close)

	runs := controller.NewRuns(18100, 18199, &tls.Config{InsecureSkipVerify: true}) //nolint:gosec // test relay
	t.Cleanup(runs.CloseAll)
	run, err := runs.Open("run-1", strings.TrimPrefix(relay.URL, "https://"), "localhost")
	if err != nil {
		t.Fatal(err)
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM([]byte(run.Certificate)) {
		t.Fatal("run certificate is no PEM")
	}
	client := &http.Client{Transport: &http.Transport{TLSClientConfig: &tls.Config{RootCAs: roots}}}
	return client, fmt.Sprintf("https://localhost:%d", run.Port), routes
}

func TestFleetRequestReachesSuperlinkWithHeadersAndBody(t *testing.T) {
	link := newSuperlink(t)
	client, base, _ := chain(t, link)
	body := bytes.Repeat([]byte("model"), 2<<20) // 10 MiB, more than any default limit
	req, _ := http.NewRequest(http.MethodPost, base+"/v1/fleet/push-messages", bytes.NewReader(body))
	req.Header.Set("flwr-public-key", "pk")
	req.Header.Set("flwr-signature", "sig")
	resp, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	answer, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusOK || !bytes.Equal(answer, append([]byte("answer:"), body...)) {
		t.Fatalf("status %d, %d bytes", resp.StatusCode, len(answer))
	}
	got := <-link.got
	if got.URL.Path != "/v1/fleet/push-messages" || got.Header.Get("flwr-public-key") != "pk" ||
		got.Header.Get("flwr-signature") != "sig" {
		t.Fatalf("SuperLink got %s with %v", got.URL.Path, got.Header)
	}
	if got.Header.Get(shared.RunIDHeader) != "" {
		t.Fatal("the run id header reached the SuperLink")
	}
}

func TestControllerRefusesControlAPI(t *testing.T) {
	client, base, _ := chain(t, newSuperlink(t))
	resp, err := client.Post(base+"/v1/control/start-run", "application/protobuf", nil)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("status %d", resp.StatusCode)
	}
}

func TestRelayRefusesUnknownAndRemovedRuns(t *testing.T) {
	client, base, routes := chain(t, newSuperlink(t))
	routes.Remove("run-1")
	resp, err := client.Post(base+"/v1/fleet/get-run", "application/protobuf", nil)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("status %d", resp.StatusCode)
	}
}

func TestRelayRefusesControlAPIAndMissingRunHeader(t *testing.T) {
	relay := httptest.NewServer(NewServer(NewRouteStore(), nil).proxyHandler())
	defer relay.Close()
	for path, want := range map[string]int{"/v1/control/list-runs": 403, "/v1/fleet/../control/x": 403, "/v1/fleet/get-run": 503} {
		resp, err := http.Post(relay.URL+path, "application/protobuf", nil)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != want {
			t.Errorf("%s: status %d, want %d", path, resp.StatusCode, want)
		}
	}
}

func TestRelayDoesNotTrustAnotherRunsCA(t *testing.T) {
	link := newSuperlink(t)
	client, base, routes := chain(t, link)
	other := newSuperlink(t)
	if err := routes.Put("run-1", strings.TrimPrefix(link.server.URL, "https://"), other.caPEM, "superlink"); err != nil {
		t.Fatal(err)
	}
	resp, err := client.Post(base+"/v1/fleet/get-run", "application/protobuf", nil)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusBadGateway {
		t.Fatalf("status %d", resp.StatusCode)
	}
}

func TestRegistrationAPI(t *testing.T) {
	routes := NewRouteStore()
	api := httptest.NewServer(NewServer(routes, nil).apiHandler())
	defer api.Close()
	link := newSuperlink(t)
	body, _ := json.Marshal(registerRequest{RunID: "7", SuperlinkAddress: "abc:8000", CACertificate: link.caPEM, ServerName: "superlink"})
	resp, err := http.Post(api.URL+"/flower-runs", "application/json", bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if _, ok := routes.Get("7"); resp.StatusCode != http.StatusNoContent || !ok {
		t.Fatalf("status %d, registered %v", resp.StatusCode, ok)
	}
	bad, _ := http.Post(api.URL+"/flower-runs", "application/json", strings.NewReader(`{"runId":"8"}`))
	bad.Body.Close()
	if bad.StatusCode != http.StatusBadRequest {
		t.Fatalf("incomplete registration: status %d", bad.StatusCode)
	}
	req, _ := http.NewRequest(http.MethodDelete, api.URL+"/flower-runs/7", nil)
	resp, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if _, ok := routes.Get("7"); ok {
		t.Fatal("route not removed")
	}
}

// The relay's FL-Net TLS config demands a client certificate; the Flower proxy must not, and must leave it unchanged.
func TestProxyAsksNoClientCertificate(t *testing.T) {
	relayConfig := &tls.Config{ClientAuth: tls.RequireAnyClientCert}
	server := NewServer(NewRouteStore(), relayConfig)

	if server.tlsConfig.ClientAuth != tls.NoClientCert {
		t.Fatalf("proxy ClientAuth = %v, want NoClientCert", server.tlsConfig.ClientAuth)
	}
	if relayConfig.ClientAuth != tls.RequireAnyClientCert {
		t.Fatal("the relay's own TLS config was changed")
	}
	if NewServer(NewRouteStore(), nil).tlsConfig != nil {
		t.Fatal("no TLS config must stay no TLS config")
	}
}
