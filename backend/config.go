package main

import (
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

type Config struct {
	Host           string
	Port           string
	RefBucket      string
	RefPrefix      string
	LiveBucket     string
	LivePrefix     string
	CacheDir       string
	LiveTTL        time.Duration
	VigicruesTTL   time.Duration
	AllowedOrigins []string
	FrontendDir    string
}

func LoadConfig() Config {
	cfg := Config{
		Host:           envOrDefault("HOST", "0.0.0.0"),
		Port:           envOrDefault("PORT", "8080"),
		RefBucket:      envOrDefault("FLOOD_REF_BUCKET", "generalinfos"),
		RefPrefix:      strings.Trim(envOrDefault("FLOOD_REF_PREFIX", "floodnowcasting/reference"), "/"),
		LiveBucket:     envOrDefault("FLOOD_LIVE_BUCKET", "inference_result_meteolibre_forecast"),
		LivePrefix:     strings.Trim(envOrDefault("FLOOD_LIVE_PREFIX", "last_available"), "/"),
		CacheDir:       envOrDefault("FLOOD_CACHE_DIR", "/tmp/floodnowcast_web_cache"),
		LiveTTL:        time.Duration(envIntOrDefault("FLOOD_LIVE_TTL_SEC", 60)) * time.Second,
		VigicruesTTL:   time.Duration(envIntOrDefault("FLOOD_VIGICRUES_TTL_SEC", 120)) * time.Second,
		AllowedOrigins: parseCSV(envOrDefault("ALLOWED_ORIGINS", "*")),
		FrontendDir:    os.Getenv("FLOOD_FRONTEND_DIR"),
	}

	if cfg.FrontendDir == "" {
		// Convenience for local development when running from repo root or backend/.
		for _, candidate := range []string{"frontend", "../frontend"} {
			if info, err := os.Stat(filepath.Join(candidate, "index.html")); err == nil && !info.IsDir() {
				cfg.FrontendDir = candidate
				break
			}
		}
	}

	return cfg
}

func envOrDefault(key, fallback string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return fallback
}

func envIntOrDefault(key string, fallback int) int {
	v := strings.TrimSpace(os.Getenv(key))
	if v == "" {
		return fallback
	}
	n, err := strconv.Atoi(v)
	if err != nil || n <= 0 {
		return fallback
	}
	return n
}

func parseCSV(raw string) []string {
	parts := strings.Split(raw, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if trimmed := strings.TrimSpace(p); trimmed != "" {
			out = append(out, trimmed)
		}
	}
	if len(out) == 0 {
		return []string{"*"}
	}
	return out
}
