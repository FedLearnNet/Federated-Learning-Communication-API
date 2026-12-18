package flower

import (
	"bytes"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"net"
	"net/http"
	"os"
	"testing"
	"time"
)

func TestOpenIsIdempotentAndClosingFreesThePort(t *testing.T) {
	runs := NewRuns(18200, 18201, nil)
	defer runs.CloseAll()
	first, err := runs.Open("a", "relay:9142", "controller")
	if err != nil {
		t.Fatal(err)
	}
	again, _ := runs.Open("a", "relay:9142", "controller")
	if again.Port != first.Port || again.Certificate != first.Certificate {
		t.Fatal("registering a run twice gave a second listener")
	}
	second, err := runs.Open("b", "relay:9142", "controller")
	if err != nil || second.Port == first.Port {
		t.Fatalf("second run: %v, port %d", err, second.Port)
	}
	if _, err := runs.Open("c", "relay:9142", "controller"); err == nil {
		t.Fatal("a third run fitted into a range of two ports")
	}
	runs.Close("a")
	if _, err := runs.Open("c", "relay:9142", "controller"); err != nil {
		t.Fatalf("closed run's port not reused: %v", err)
	}
}

func TestCertificateIsForTheHostname(t *testing.T) {
	runs := NewRuns(18210, 18219, nil)
	defer runs.CloseAll()
	run, err := runs.Open("a", "relay:9142", "fl-client-1-controller")
	if err != nil {
		t.Fatal(err)
	}
	block, _ := pem.Decode([]byte(run.Certificate))
	cert, err := x509.ParseCertificate(block.Bytes)
	if err != nil {
		t.Fatal(err)
	}
	if err := cert.VerifyHostname("fl-client-1-controller"); err != nil {
		t.Fatal(err)
	}
}

func TestAPI(t *testing.T) {
	runs := NewRuns(18220, 18229, nil)
	defer runs.CloseAll()
	api := NewAPIServer(runs)
	listener, _ := net.Listen("tcp", "127.0.0.1:0")
	port := listener.Addr().(*net.TCPAddr).Port
	listener.Close()
	go func() { _ = api.Start("127.0.0.1", port) }()
	defer api.Shutdown()
	base := "http://" + net.JoinHostPort("127.0.0.1", fmt.Sprint(port))
	waitUp(t, base+"/healthz")

	body, _ := json.Marshal(openRequest{RunID: "5", RelayAddress: "relay:9142", Hostname: "controller"})
	resp, err := http.Post(base+"/flower-runs", "application/json", bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	var opened openResponse
	_ = json.NewDecoder(resp.Body).Decode(&opened)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || opened.Host != "controller" || opened.Port < 18220 || opened.Certificate == "" {
		t.Fatalf("status %d, %+v", resp.StatusCode, opened)
	}
	req, _ := http.NewRequest(http.MethodDelete, base+"/flower-runs/5", nil)
	resp, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if len(runs.runs) != 0 {
		t.Fatal("run not closed")
	}
	bad, _ := http.Post(base+"/flower-runs", "application/json", bytes.NewReader([]byte(`{"hostname":"x"}`)))
	bad.Body.Close()
	if bad.StatusCode != http.StatusBadRequest {
		t.Fatalf("incomplete registration: status %d", bad.StatusCode)
	}
}

func TestHostnameDefaultsToThisHost(t *testing.T) {
	runs := NewRuns(18230, 18239, nil)
	defer runs.CloseAll()
	run, err := runs.Open("a", "relay:9142", "")
	host, _ := os.Hostname()
	if err != nil || run.Host != host {
		t.Fatalf("%v, host %q, want %q", err, run.Host, host)
	}
}

func TestRelayTLSRefusesUnverifiedInProd(t *testing.T) {
	if _, err := RelayTLS("prod", "self-signed"); err == nil {
		t.Fatal("prod accepted a self-signed relay")
	}
	if cfg, err := RelayTLS("dev", ""); err != nil || !cfg.InsecureSkipVerify {
		t.Fatalf("dev default: %v %v", cfg, err)
	}
}

func waitUp(t *testing.T, url string) {
	t.Helper()
	for i := 0; i < 100; i++ {
		if resp, err := http.Get(url); err == nil {
			resp.Body.Close()
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("API did not start")
}
