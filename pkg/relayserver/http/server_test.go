package http

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net"
	nethttp "net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	bridge "fc_controller/pkg/relayserver/bridge"
	enums "fc_controller/pkg/shared/enums"
	flrun "fc_controller/pkg/shared/flrun"
	shared "fc_controller/pkg/shared/link"
	"fc_controller/pkg/shared/util"
)

func postSign(t *testing.T, s *RelayServiceHTTP, body []byte) *httptest.ResponseRecorder {
	t.Helper()
	rec := httptest.NewRecorder()
	s.handleSignFLRunCert(rec, httptest.NewRequest(nethttp.MethodPost, "/sign-fl-run-cert", bytes.NewReader(body)))
	return rec
}

func signBody(t *testing.T, channel string, clientID shared.ClientID, csrPEM []byte) []byte {
	t.Helper()
	body, err := json.Marshal(signFLRunCertRequest{Channel: channel, ClientID: clientID, CSR: string(csrPEM)})
	if err != nil {
		t.Fatal(err)
	}
	return body
}

func TestHandleSignFLRunCert(t *testing.T) {
	store := bridge.NewFlRunStore()
	s := NewHTTPServer(store)
	flRun, err := store.Create(2, enums.AppVersionV2)
	if err != nil {
		t.Fatal(err)
	}
	channel := flRun.Channel.ToString()
	clientID := flRun.ClientIDOrder[0]
	_, csrPEM, err := util.GenerateClientCSR(clientID.ToString())
	if err != nil {
		t.Fatal(err)
	}
	_, otherKeyCSRPEM, err := util.GenerateClientCSR(clientID.ToString())
	if err != nil {
		t.Fatal(err)
	}
	unknownID, err := shared.NewClientID()
	if err != nil {
		t.Fatal(err)
	}
	_, unknownCSRPEM, err := util.GenerateClientCSR(unknownID.ToString())
	if err != nil {
		t.Fatal(err)
	}

	rec := postSign(t, s, signBody(t, channel, clientID, csrPEM))
	if rec.Code != nethttp.StatusOK {
		t.Fatalf("expected 200, got %d: %s", rec.Code, rec.Body.String())
	}
	var resp signFLRunCertResponse
	if err := json.NewDecoder(rec.Body).Decode(&resp); err != nil || resp.Certificate == "" {
		t.Fatalf("expected a certificate in the response, got %+v (err: %v)", resp, err)
	}

	cases := map[string]struct {
		body []byte
		want int
	}{
		"invalid JSON":           {[]byte("not json"), nethttp.StatusBadRequest},
		"invalid channel":        {signBody(t, "nope", clientID, csrPEM), nethttp.StatusBadRequest},
		"unknown channel":        {signBody(t, shared.NewChannel().ToString(), clientID, csrPEM), nethttp.StatusNotFound},
		"unknown client":         {signBody(t, channel, unknownID, unknownCSRPEM), nethttp.StatusNotFound},
		"invalid CSR":            {signBody(t, channel, clientID, []byte("not a csr")), nethttp.StatusBadRequest},
		"CSR of another client":  {signBody(t, channel, flRun.ClientIDOrder[1], csrPEM), nethttp.StatusBadRequest},
		"second key for client":  {signBody(t, channel, clientID, otherKeyCSRPEM), nethttp.StatusConflict},
		"same key again (retry)": {signBody(t, channel, clientID, csrPEM), nethttp.StatusOK},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			if rec := postSign(t, s, tc.body); rec.Code != tc.want {
				t.Errorf("expected %d, got %d: %s", tc.want, rec.Code, rec.Body.String())
			}
		})
	}
}

func TestHandleCreateFLRun_MaxNumClientsBounds(t *testing.T) {
	s := NewHTTPServer(bridge.NewFlRunStore())
	tests := []struct {
		maxNumClients int
		want          int
	}{
		{0, nethttp.StatusBadRequest},
		{1, nethttp.StatusOK},
		{flrun.MAX_CLIENTS_PER_RUN + 1, nethttp.StatusBadRequest},
		{1_000_000_000, nethttp.StatusBadRequest},
	}
	for _, tt := range tests {
		body, err := json.Marshal(createFLRunRequest{MaxNumClients: tt.maxNumClients, AppVersion: "v2"})
		if err != nil {
			t.Fatal(err)
		}
		rec := httptest.NewRecorder()
		s.handleCreateFLRun(rec, httptest.NewRequest(nethttp.MethodPost, "/create-fl-run", bytes.NewReader(body)))
		if rec.Code != tt.want {
			t.Errorf("maxNumClients=%d: expected %d, got %d: %s", tt.maxNumClients, tt.want, rec.Code, rec.Body.String())
		}
	}
}

func TestHandleCreateFLRun_RejectsOversizedBody(t *testing.T) {
	s := NewHTTPServer(bridge.NewFlRunStore())
	body := []byte(`{"appVersion":"v2","maxNumClients":1,"pad":"` + strings.Repeat("a", maxSmallRequestBytes) + `"}`)
	rec := httptest.NewRecorder()
	s.handleCreateFLRun(rec, httptest.NewRequest(nethttp.MethodPost, "/create-fl-run", bytes.NewReader(body)))
	if rec.Code != nethttp.StatusBadRequest {
		t.Fatalf("expected 400, got %d", rec.Code)
	}
}

// The HTTP API listens on the given host only: a server bound to 127.0.0.1 answers there.
func TestStartServerBindsToItsHost(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := listener.Addr().(*net.TCPAddr).Port
	listener.Close()

	s := NewHTTPServer(bridge.NewFlRunStore())
	// Not shut down: the server goroutine owns s.listener, and the test process ends anyway.
	go func() { _ = s.StartServer("127.0.0.1", port) }()

	url := fmt.Sprintf("http://127.0.0.1:%d/healthz", port)
	deadline := time.Now().Add(5 * time.Second)
	for {
		resp, err := nethttp.Get(url)
		if err == nil {
			resp.Body.Close()
			if resp.StatusCode != nethttp.StatusOK {
				t.Fatalf("healthz = %d", resp.StatusCode)
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("relay HTTP API not listening on 127.0.0.1:%d: %v", port, err)
		}
		time.Sleep(20 * time.Millisecond)
	}
}
