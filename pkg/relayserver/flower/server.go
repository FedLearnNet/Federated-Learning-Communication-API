package flower

import (
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"time"

	shared "fc_controller/pkg/shared/flower"
	"fc_controller/pkg/shared/logger"
	"fc_controller/pkg/shared/util"

	"github.com/gorilla/mux"
)

const FLOWER = "FLOWER"

// Server is the relay's Flower proxy and the API that registers its runs.
type Server struct {
	routes    *RouteStore
	tlsConfig *tls.Config
	proxy     *http.Server
	api       *http.Server
}

// NewServer creates the proxy; tlsConfig is the relay's own certificate, nil only when the relay runs without TLS.
// The proxy asks no client certificate, whatever tlsConfig says: the FL-Net relay's config demands one (mTLS with
// each run's CA), but the controllers' Flower connections carry none, and Flower authenticates its SuperNodes itself.
func NewServer(routes *RouteStore, tlsConfig *tls.Config) *Server {
	return &Server{routes: routes, tlsConfig: withoutClientCert(tlsConfig)}
}

func withoutClientCert(tlsConfig *tls.Config) *tls.Config {
	if tlsConfig == nil {
		return nil
	}
	own := tlsConfig.Clone()
	own.ClientAuth = tls.NoClientCert
	return own
}

// StartProxy serves the controllers' Flower requests on port and blocks until it stops.
func (s *Server) StartProxy(port int) error {
	s.proxy = &http.Server{
		Addr:              fmt.Sprintf("0.0.0.0:%d", port),
		Handler:           s.proxyHandler(),
		TLSConfig:         s.tlsConfig,
		ReadHeaderTimeout: 30 * time.Second,
		IdleTimeout:       shared.IdleTimeout,
	}
	logger.Info(FLOWER, "", "Flower proxy listening on port %d", port)
	var err error
	if s.tlsConfig == nil {
		err = s.proxy.ListenAndServe()
	} else {
		err = s.proxy.ListenAndServeTLS("", "")
	}
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}

// StartAPI serves the run registration on host:port (host empty for all interfaces) and blocks until it stops.
func (s *Server) StartAPI(host string, port int) error {
	s.api = &http.Server{
		Addr:              net.JoinHostPort(host, fmt.Sprint(port)),
		Handler:           s.apiHandler(),
		ReadHeaderTimeout: 30 * time.Second,
		IdleTimeout:       shared.IdleTimeout,
	}
	logger.Info(FLOWER, "", "Flower API listening on %s", s.api.Addr)
	err := s.api.ListenAndServe()
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}

// Shutdown closes both servers.
func (s *Server) Shutdown() {
	for _, server := range []*http.Server{s.proxy, s.api} {
		if server != nil {
			_ = server.Close()
		}
	}
}

func (s *Server) proxyHandler() http.Handler {
	proxy := &httputil.ReverseProxy{
		Rewrite: func(r *httputil.ProxyRequest) {
			route := r.In.Context().Value(routeKey{}).(*Route)
			r.SetURL(&url.URL{Scheme: "https", Host: route.superlinkAddress})
			// Rewrite already drops X-Forwarded-For; the run id is the relay's business only.
			r.Out.Header.Del(shared.RunIDHeader)
		},
		Transport: routeTransport{},
		// Streams the models through, whatever their size.
		FlushInterval: -1,
		ErrorHandler: func(w http.ResponseWriter, r *http.Request, err error) {
			// r is the outgoing request, without the run id header: the route knows it.
			logger.Warn(FLOWER, r.Context().Value(routeKey{}).(*Route).runID, "SuperLink not reachable: %v", err)
			http.Error(w, "the run's SuperLink is not reachable", http.StatusBadGateway)
		},
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !shared.IsFleetRequest(r) {
			http.Error(w, "only Flower's Fleet API is relayed", http.StatusForbidden)
			return
		}
		runID := r.Header.Get(shared.RunIDHeader)
		route, ok := s.routes.Get(runID)
		if !ok {
			// 503, not 404: the SuperNode retries it (Flower gives up on 404). A clinic may connect before the
			// platform has registered the run, once its SuperLink's container started.
			http.Error(w, "unknown Flower run", http.StatusServiceUnavailable)
			return
		}
		proxy.ServeHTTP(w, r.WithContext(withRoute(r.Context(), route)))
	})
}

type registerRequest struct {
	RunID            string `json:"runId"`
	SuperlinkAddress string `json:"superlinkAddress"`
	CACertificate    string `json:"caCertificate"`
	ServerName       string `json:"serverName"`
}

func (s *Server) apiHandler() http.Handler {
	r := mux.NewRouter()
	r.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) { util.HandleHealthz(w) }).
		Methods(http.MethodGet, http.MethodHead)
	r.HandleFunc("/flower-runs", s.handleRegister).Methods(http.MethodPost)
	r.HandleFunc("/flower-runs/{runId}", s.handleRemove).Methods(http.MethodDelete)
	return r
}

func (s *Server) handleRegister(w http.ResponseWriter, r *http.Request) {
	defer r.Body.Close()
	var req registerRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "invalid JSON body", http.StatusBadRequest)
		return
	}
	if err := s.routes.Put(req.RunID, req.SuperlinkAddress, req.CACertificate, req.ServerName); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	logger.Info(FLOWER, req.RunID, "Flower run routed to %s", req.SuperlinkAddress)
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) handleRemove(w http.ResponseWriter, r *http.Request) {
	runID := mux.Vars(r)["runId"]
	s.routes.Remove(runID)
	logger.Info(FLOWER, runID, "Flower run route removed")
	w.WriteHeader(http.StatusNoContent)
}
