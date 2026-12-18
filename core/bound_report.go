package core

import (
	"encoding/json"
	"io"
	"net/http"
)

func (s *APIServer) handleBoundReport(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	var req struct {
		Project  string `json:"project"`
		Handle   string `json:"handle"`
		ReportID string `json:"report_id"`
		Text     string `json:"text"`
	}
	decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, 20000))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&req); err != nil || req.Project == "" || decoder.Decode(new(any)) != io.EOF {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	s.mu.RLock()
	engine := s.engines[req.Project]
	s.mu.RUnlock()
	if engine != nil {
		if agent, ok := engine.agent.(BoundAgent); ok && agent.SubmitReport(req.Handle, req.ReportID, req.Text) == nil {
			w.WriteHeader(http.StatusAccepted)
			return
		}
	}
	w.WriteHeader(http.StatusForbidden)
}
