package flower

import (
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"time"

	shared "fc_controller/pkg/shared/flower"
	"fc_controller/pkg/shared/logger"
	"fc_controller/pkg/shared/util"

	"github.com/gorilla/mux"
)

// APIServer is the controller's Flower API for the Local Learning API.
type APIServer struct {
	runs   *Runs
	server *http.Server
}

func NewAPIServer(runs *Runs) *APIServer {
	return &APIServer{runs: runs}
}

// openRequest registers a run. Where its traffic goes is not part of it: that is the controller's configuration.
type openRequest struct {
	RunID    string `json:"runId"`
	Hostname string `json:"hostname"`
}

type openResponse struct {
	Host        string `json:"host"`
	Port        int    `json:"port"`
	Certificate string `json:"certificate"`
}

// Start serves the API on host:port (host empty for all interfaces) and blocks until it stops.
func (s *APIServer) Start(host string, port int) error {
	r := mux.NewRouter()
	r.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) { util.HandleHealthz(w) }).
		Methods(http.MethodGet, http.MethodHead)
	r.HandleFunc("/flower-runs", s.handleOpen).Methods(http.MethodPost)
	r.HandleFunc("/flower-runs/{runId}", s.handleClose).Methods(http.MethodDelete)
	s.server = &http.Server{
		Addr:              net.JoinHostPort(host, fmt.Sprint(port)),
		Handler:           r,
		ReadHeaderTimeout: 30 * time.Second,
		IdleTimeout:       shared.IdleTimeout,
	}
	logger.Info(FLOWER, "", "Flower API listening on %s", s.server.Addr)
	err := s.server.ListenAndServe()
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}

// Shutdown closes the API and every run's listener.
func (s *APIServer) Shutdown() {
	if s.server != nil {
		_ = s.server.Close()
	}
	s.runs.CloseAll()
}

func (s *APIServer) handleOpen(w http.ResponseWriter, r *http.Request) {
	defer r.Body.Close()
	var req openRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "invalid JSON body", http.StatusBadRequest)
		return
	}
	run, err := s.runs.Open(req.RunID, req.Hostname)
	if err != nil {
		logger.Error(FLOWER, req.RunID, "Opening the Flower run failed: %v", err)
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(openResponse{Host: run.Host, Port: run.Port, Certificate: run.Certificate})
}

func (s *APIServer) handleClose(w http.ResponseWriter, r *http.Request) {
	s.runs.Close(mux.Vars(r)["runId"])
	w.WriteHeader(http.StatusNoContent)
}
