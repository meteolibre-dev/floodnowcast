package main

import (
	"bytes"
	"compress/gzip"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"path/filepath"
	"strconv"
	"strings"
)

type Server struct {
	cfg     Config
	service *FloodService
	logger  *slog.Logger
	mux     *http.ServeMux
}

func NewServer(cfg Config, service *FloodService, logger *slog.Logger) *Server {
	if logger == nil {
		logger = slog.Default()
	}
	s := &Server{
		cfg:     cfg,
		service: service,
		logger:  logger,
		mux:     http.NewServeMux(),
	}
	s.routes()
	return s
}

func (s *Server) Handler() http.Handler {
	return s.corsMiddleware(s.mux)
}

func (s *Server) routes() {
	s.mux.HandleFunc("GET /{$}", s.handleIndex)
	s.mux.HandleFunc("GET /api/health", s.handleHealth)
	s.mux.HandleFunc("GET /api/basins/geometry/{level}", s.handleBasinsGeometry)
	s.mux.HandleFunc("GET /api/flood/summary", s.handleFloodSummary)
	s.mux.HandleFunc("GET /api/flood/basins", s.handleFloodBasins)
	s.mux.HandleFunc("GET /api/vigicrues", s.handleVigicrues)
}

func (s *Server) corsMiddleware(next http.Handler) http.Handler {
	allowAll := len(s.cfg.AllowedOrigins) == 1 && s.cfg.AllowedOrigins[0] == "*"
	allowedSet := make(map[string]struct{}, len(s.cfg.AllowedOrigins))
	for _, o := range s.cfg.AllowedOrigins {
		allowedSet[o] = struct{}{}
	}

	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		origin := r.Header.Get("Origin")
		if allowAll {
			w.Header().Set("Access-Control-Allow-Origin", "*")
		} else if origin != "" {
			if _, ok := allowedSet[origin]; ok {
				w.Header().Set("Access-Control-Allow-Origin", origin)
				w.Header().Add("Vary", "Origin")
			}
		}
		w.Header().Set("Access-Control-Allow-Methods", "GET, HEAD, OPTIONS")
		w.Header().Set("Access-Control-Allow-Headers", "*")

		if r.Method == http.MethodOptions {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		next.ServeHTTP(w, r)
	})
}

func (s *Server) handleIndex(w http.ResponseWriter, r *http.Request) {
	if s.cfg.FrontendDir != "" {
		http.ServeFile(w, r, filepath.Join(s.cfg.FrontendDir, "index.html"))
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{
		"status":  "ok",
		"service": "floodnowcast-europe",
	})
}

func (s *Server) handleHealth(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{
		"status":  "ok",
		"service": "floodnowcast-europe",
	})
}

func (s *Server) handleBasinsGeometry(w http.ResponseWriter, r *http.Request) {
	levelStr := r.PathValue("level")
	level, err := strconv.Atoi(levelStr)
	if err != nil || level < 7 || level > 9 {
		writeJSONError(w, http.StatusBadRequest, "level must be 7, 8, or 9")
		return
	}

	gz, err := s.service.GetGeometryGzip(r.Context(), level)
	if err != nil {
		if errors.Is(err, ErrNotFound) {
			writeJSONError(w, http.StatusNotFound, fmt.Sprintf("Missing reference geometry hybas_eu_lev%02d_simplified.geojson", level))
			return
		}
		s.logger.Error("failed to fetch basin geometry", "level", level, "error", err)
		writeJSONError(w, http.StatusInternalServerError, "Failed to load reference geometry")
		return
	}

	writeGzipped(w, r, "application/geo+json", "public, max-age=86400", gz)
}

func (s *Server) handleFloodSummary(w http.ResponseWriter, r *http.Request) {
	gz, err := s.service.GetLiveSummaryGzip(r.Context())
	if err != nil {
		if errors.Is(err, ErrNotFound) {
			writeJSONError(w, http.StatusServiceUnavailable, "Live flood_basins data not yet published in GCS. Run publish_last_available.py first.")
			return
		}
		s.logger.Error("failed to fetch live flood summary", "error", err)
		writeJSONError(w, http.StatusInternalServerError, "Failed to load live flood summary")
		return
	}

	cacheControl := fmt.Sprintf("public, max-age=%d", int(s.cfg.LiveTTL.Seconds()))
	writeGzipped(w, r, "application/json", cacheControl, gz)
}

func (s *Server) handleFloodBasins(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()

	level := 8
	if rawLevel := q.Get("level"); rawLevel != "" {
		v, err := strconv.Atoi(rawLevel)
		if err != nil || v < 7 || v > 9 {
			writeJSONError(w, http.StatusBadRequest, "level must be 7, 8, or 9")
			return
		}
		level = v
	}

	minRatio := 0.0
	if rawMinRatio := q.Get("min_ratio"); rawMinRatio != "" {
		v, err := strconv.ParseFloat(rawMinRatio, 64)
		if err != nil || v < 0 {
			writeJSONError(w, http.StatusBadRequest, "min_ratio must be a number >= 0")
			return
		}
		minRatio = v
	}

	gz, err := s.service.GetLiveBasinsGzip(r.Context(), level, minRatio)
	if err != nil {
		if errors.Is(err, ErrNotFound) {
			writeJSONError(w, http.StatusServiceUnavailable, "Live flood_basins data not yet published in GCS. Run publish_last_available.py first.")
			return
		}
		s.logger.Error("failed to fetch live flood basins", "level", level, "min_ratio", minRatio, "error", err)
		writeJSONError(w, http.StatusInternalServerError, "Failed to load live flood basins")
		return
	}

	cacheControl := fmt.Sprintf("public, max-age=%d", int(s.cfg.LiveTTL.Seconds()))
	writeGzipped(w, r, "application/json", cacheControl, gz)
}

func (s *Server) handleVigicrues(w http.ResponseWriter, r *http.Request) {
	gz, err := s.service.GetVigicruesGzip(r.Context())
	if err != nil {
		if errors.Is(err, ErrNotFound) {
			writeJSONError(w, http.StatusServiceUnavailable, "Vigicrues GeoJSON not yet published in GCS.")
			return
		}
		s.logger.Error("failed to fetch vigicrues geojson", "error", err)
		writeJSONError(w, http.StatusInternalServerError, "Failed to load Vigicrues GeoJSON")
		return
	}

	cacheControl := fmt.Sprintf("public, max-age=%d", int(s.cfg.VigicruesTTL.Seconds()))
	writeGzipped(w, r, "application/geo+json", cacheControl, gz)
}

func writeGzipped(w http.ResponseWriter, r *http.Request, contentType, cacheControl string, gz []byte) {
	w.Header().Set("Content-Type", contentType)
	w.Header().Set("Cache-Control", cacheControl)
	w.Header().Add("Vary", "Accept-Encoding")

	if strings.Contains(r.Header.Get("Accept-Encoding"), "gzip") {
		w.Header().Set("Content-Encoding", "gzip")
		w.Header().Set("Content-Length", strconv.Itoa(len(gz)))
		w.WriteHeader(http.StatusOK)
		if r.Method != http.MethodHead {
			_, _ = w.Write(gz)
		}
		return
	}

	gr, err := gzip.NewReader(bytes.NewReader(gz))
	if err != nil {
		writeJSONError(w, http.StatusInternalServerError, "Failed to decompress response")
		return
	}
	defer gr.Close()

	w.WriteHeader(http.StatusOK)
	if r.Method != http.MethodHead {
		_, _ = io.Copy(w, gr)
	}
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}

func writeJSONError(w http.ResponseWriter, status int, detail string) {
	writeJSON(w, status, map[string]string{"detail": detail})
}
