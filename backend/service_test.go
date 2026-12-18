package main

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/parquet-go/parquet-go"
)

type mockObjectStore struct {
	objects map[string][]byte
	calls   atomic.Int32
}

func (m *mockObjectStore) ReadObject(_ context.Context, bucket, object string) ([]byte, error) {
	m.calls.Add(1)
	key := bucket + "/" + object
	data, ok := m.objects[key]
	if !ok {
		return nil, ErrNotFound
	}
	return data, nil
}

func f32Ptr(v float32) *float32 { return &v }
func i32Ptr(v int32) *int32     { return &v }

func buildTestParquet(t *testing.T) []byte {
	t.Helper()
	nan := float32(math.NaN())
	rows := []parquetBasinRow{
		{
			Level:            8,
			HybasID:          2080001770,
			ResponseTimeH:    f32Ptr(12.5),
			EstReturnPeriodY: f32Ptr(45.0),
			Obs1hMM:          f32Ptr(5.2),
			Obs3hMM:          f32Ptr(14.1),
			Obs6hMM:          f32Ptr(21.4),
			Obs12hMM:         f32Ptr(28.0),
			Fc1hMM:           f32Ptr(8.0),
			Fc3hMM:           f32Ptr(20.5),
			Fc6hMM:           f32Ptr(38.2),
			Peak1hMM:         f32Ptr(10.0),
			Peak3hMM:         f32Ptr(25.0),
			Peak6hMM:         f32Ptr(41.8),
			Total6hMM:        f32Ptr(41.8),
			Total12hMM:       f32Ptr(59.6),
			RL10Areal1h:      f32Ptr(nan), // Verify NaN becomes JSON null
			RL10Areal3h:      f32Ptr(22.5),
			RL10Areal6h:      f32Ptr(30.0),
			RL10Areal12h:     f32Ptr(40.0),
			Ratio1h:          f32Ptr(0.5),
			Ratio3h:          f32Ptr(1.11),
			Ratio6h:          f32Ptr(1.15),
			Ratio12h:         f32Ptr(1.21),
			MaxRatio:         f32Ptr(1.30),
			AlertLevel:       i32Ptr(2),
		},
		{
			Level:      8,
			HybasID:    2080009999,
			MaxRatio:   f32Ptr(0.15),
			AlertLevel: i32Ptr(0),
		},
		{
			Level:      7,
			HybasID:    2070001000,
			MaxRatio:   f32Ptr(1.60),
			AlertLevel: i32Ptr(3),
		},
	}

	var buf bytes.Buffer
	w := parquet.NewGenericWriter[parquetBasinRow](&buf)
	if _, err := w.Write(rows); err != nil {
		t.Fatalf("write parquet rows: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("close parquet writer: %v", err)
	}
	return buf.Bytes()
}

func TestHandlersEndToEnd(t *testing.T) {
	pqBytes := buildTestParquet(t)
	summaryJSON := `{"obs_latest_ts":"202612071500","forecast_run_time":"2026-12-07_15-00_europe","forecast_horizon_h":6,"counts":{"lev08":{"total":2,"yellow_1":0,"orange_2":1,"red_3":0}}}`
	geomJSON := `{"type":"FeatureCollection","features":[]}`
	vigiJSON := `{"type":"FeatureCollection","features":[{"type":"Feature","properties":{"NivInfViCr":2}}]}`

	store := &mockObjectStore{
		objects: map[string][]byte{
			"ref-bucket/ref/hybas_eu_lev08_simplified.geojson": []byte(geomJSON),
			"live-bucket/live/flood_basins_summary.json":       []byte(summaryJSON),
			"live-bucket/live/flood_basins.parquet":            pqBytes,
			"live-bucket/live/vigicrues.geojson":               []byte(vigiJSON),
		},
	}

	cfg := Config{
		RefBucket:      "ref-bucket",
		RefPrefix:      "ref",
		LiveBucket:     "live-bucket",
		LivePrefix:     "live",
		CacheDir:       t.TempDir(),
		LiveTTL:        60 * time.Second,
		VigicruesTTL:   120 * time.Second,
		AllowedOrigins: []string{"*"},
	}

	svc := NewFloodService(cfg, store, nil)
	srv := NewServer(cfg, svc, nil)
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	// 1. Health check
	resp, err := http.Get(ts.URL + "/api/health")
	if err != nil {
		t.Fatalf("GET /api/health: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200, got %d", resp.StatusCode)
	}

	// 2. Geometry valid + gzip
	req, _ := http.NewRequest(http.MethodGet, ts.URL+"/api/basins/geometry/8", nil)
	req.Header.Set("Accept-Encoding", "gzip")
	gResp, err := (&http.Client{Transport: &http.Transport{DisableCompression: true}}).Do(req)
	if err != nil {
		t.Fatalf("GET /api/basins/geometry/8: %v", err)
	}
	defer gResp.Body.Close()
	if gResp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200, got %d", gResp.StatusCode)
	}
	if gResp.Header.Get("Content-Encoding") != "gzip" {
		t.Fatalf("expected gzip Content-Encoding, got %q", gResp.Header.Get("Content-Encoding"))
	}
	gr, err := gzip.NewReader(gResp.Body)
	if err != nil {
		t.Fatalf("gzip reader: %v", err)
	}
	decodedGeom, _ := io.ReadAll(gr)
	gr.Close()
	if string(decodedGeom) != geomJSON {
		t.Fatalf("unexpected geometry body: %s", string(decodedGeom))
	}

	// 3. Geometry invalid level -> 400
	badResp, err := http.Get(ts.URL + "/api/basins/geometry/6")
	if err != nil {
		t.Fatalf("GET invalid geometry: %v", err)
	}
	badResp.Body.Close()
	if badResp.StatusCode != http.StatusBadRequest {
		t.Fatalf("expected 400 for level 6, got %d", badResp.StatusCode)
	}

	// 4. Geometry missing in GCS -> 404
	missResp, err := http.Get(ts.URL + "/api/basins/geometry/9")
	if err != nil {
		t.Fatalf("GET missing geometry: %v", err)
	}
	missResp.Body.Close()
	if missResp.StatusCode != http.StatusNotFound {
		t.Fatalf("expected 404 for missing level 9, got %d", missResp.StatusCode)
	}

	// 5. Flood summary (plain, non-gzip)
	sResp, err := http.Get(ts.URL + "/api/flood/summary")
	if err != nil {
		t.Fatalf("GET /api/flood/summary: %v", err)
	}
	sBody, _ := io.ReadAll(sResp.Body)
	sResp.Body.Close()
	if sResp.StatusCode != http.StatusOK || string(sBody) != summaryJSON {
		t.Fatalf("unexpected summary status=%d body=%s", sResp.StatusCode, string(sBody))
	}

	// 6. Flood basins default level=8 (should hit cache, verify NaN -> null)
	bResp, err := http.Get(ts.URL + "/api/flood/basins?level=8")
	if err != nil {
		t.Fatalf("GET /api/flood/basins: %v", err)
	}
	var payload BasinsResponse
	if err := json.NewDecoder(bResp.Body).Decode(&payload); err != nil {
		t.Fatalf("decode basins response: %v", err)
	}
	bResp.Body.Close()
	if payload.Level != 8 || payload.Count != 2 {
		t.Fatalf("expected level=8 count=2, got level=%d count=%d", payload.Level, payload.Count)
	}
	if payload.ForecastHorizonH == nil || *payload.ForecastHorizonH != 6 {
		t.Fatalf("expected forecast_horizon_h=6, got %v", payload.ForecastHorizonH)
	}
	b1, ok := payload.Basins["2080001770"]
	if !ok {
		t.Fatalf("missing basin 2080001770")
	}
	if b1.RL10Areal1h != nil {
		t.Fatalf("expected NaN rl10_areal_1h to serialize as null, got %v", *b1.RL10Areal1h)
	}
	if b1.Obs6hMM == nil || math.Abs(float64(*b1.Obs6hMM)-21.4) > 1e-4 {
		t.Fatalf("unexpected obs_6h_mm: %v", b1.Obs6hMM)
	}
	if b1.Fc6hMM == nil || math.Abs(float64(*b1.Fc6hMM)-38.2) > 1e-4 {
		t.Fatalf("unexpected fc_6h_mm: %v", b1.Fc6hMM)
	}
	if b1.Peak6hMM == nil || math.Abs(float64(*b1.Peak6hMM)-41.8) > 1e-4 {
		t.Fatalf("unexpected peak_6h_mm: %v", b1.Peak6hMM)
	}
	if b1.MaxRatio == nil || math.Abs(float64(*b1.MaxRatio)-1.30) > 1e-4 {
		t.Fatalf("unexpected max_ratio: %v", b1.MaxRatio)
	}

	// 7. Flood basins with min_ratio filter
	fResp, err := http.Get(ts.URL + "/api/flood/basins?level=8&min_ratio=1.0")
	if err != nil {
		t.Fatalf("GET filtered basins: %v", err)
	}
	var filtered BasinsResponse
	if err := json.NewDecoder(fResp.Body).Decode(&filtered); err != nil {
		t.Fatalf("decode filtered basins: %v", err)
	}
	fResp.Body.Close()
	if filtered.Count != 1 {
		t.Fatalf("expected 1 filtered basin, got %d", filtered.Count)
	}

	// 8. Vigicrues
	vResp, err := http.Get(ts.URL + "/api/vigicrues")
	if err != nil {
		t.Fatalf("GET /api/vigicrues: %v", err)
	}
	vBody, _ := io.ReadAll(vResp.Body)
	vResp.Body.Close()
	if vResp.StatusCode != http.StatusOK || string(vBody) != vigiJSON {
		t.Fatalf("unexpected vigicrues status=%d body=%s", vResp.StatusCode, string(vBody))
	}

	// 9. CORS preflight
	optReq, _ := http.NewRequest(http.MethodOptions, ts.URL+"/api/flood/summary", nil)
	optReq.Header.Set("Origin", "https://meteolibre.dev")
	optResp, err := http.DefaultClient.Do(optReq)
	if err != nil {
		t.Fatalf("OPTIONS request: %v", err)
	}
	optResp.Body.Close()
	if optResp.StatusCode != http.StatusNoContent {
		t.Fatalf("expected 204 on OPTIONS, got %d", optResp.StatusCode)
	}
	if optResp.Header.Get("Access-Control-Allow-Origin") != "*" {
		t.Fatalf("expected Access-Control-Allow-Origin: *, got %q", optResp.Header.Get("Access-Control-Allow-Origin"))
	}
}

func TestParseRealSnapshotParquetIfPresent(t *testing.T) {
	samplePath := filepath.Join("..", "data", "snapshots", "20261124_2100", "flood_basins.parquet")
	raw, err := os.ReadFile(samplePath)
	if err != nil {
		t.Skip("local sample parquet not present; skipping real-file schema check")
	}

	byLevel, err := parseBasinsParquet(raw)
	if err != nil {
		t.Fatalf("parseBasinsParquet failed on real parquet: %v", err)
	}
	if len(byLevel[7]) != 2369 || len(byLevel[8]) != 7489 || len(byLevel[9]) != 19011 {
		t.Fatalf("unexpected counts: lev7=%d lev8=%d lev9=%d", len(byLevel[7]), len(byLevel[8]), len(byLevel[9]))
	}

	// Verify pre-encoding to JSON + gzip succeeds with zero NaN errors across all 28,869 rows.
	for _, lvl := range []int{7, 8, 9} {
		gz, err := encodeBasinsResponseGzip(lvl, nil, nil, nil, byLevel[lvl], 0)
		if err != nil {
			t.Fatalf("encode level %d failed: %v", lvl, err)
		}
		if len(gz) == 0 {
			t.Fatalf("empty gzipped payload for level %d", lvl)
		}
		t.Logf("level %d: %d basins -> %d bytes gzipped JSON", lvl, len(byLevel[lvl]), len(gz))
	}
}

func TestParseLegacy3hParquetCompatibility(t *testing.T) {
	type legacyRow struct {
		Level     int8     `parquet:"level"`
		HybasID   int64    `parquet:"hybas_id"`
		Fc1hMM    *float32 `parquet:"fc_1h_mm,optional"`
		Fc3hMM    *float32 `parquet:"fc_3h_mm,optional"`
		Total6hMM *float32 `parquet:"total_6h_mm,optional"`
		MaxRatio  *float32 `parquet:"max_ratio,optional"`
	}
	var buf bytes.Buffer
	w := parquet.NewGenericWriter[legacyRow](&buf)
	if _, err := w.Write([]legacyRow{{
		Level:     8,
		HybasID:   2080001111,
		Fc1hMM:    f32Ptr(3.5),
		Fc3hMM:    f32Ptr(9.0),
		Total6hMM: f32Ptr(12.5),
		MaxRatio:  f32Ptr(0.55),
	}}); err != nil {
		t.Fatalf("write legacy parquet: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("close legacy parquet: %v", err)
	}

	byLevel, err := parseBasinsParquet(buf.Bytes())
	if err != nil {
		t.Fatalf("parseBasinsParquet failed on legacy 3h parquet: %v", err)
	}
	if len(byLevel[8]) != 1 {
		t.Fatalf("expected 1 basin at level 8, got %d", len(byLevel[8]))
	}
	got := byLevel[8][0]
	if got.Fc3hMM == nil || math.Abs(float64(*got.Fc3hMM)-9.0) > 1e-4 {
		t.Fatalf("unexpected fc_3h_mm: %v", got.Fc3hMM)
	}
	if got.Fc6hMM != nil || got.Obs6hMM != nil || got.Peak6hMM != nil {
		t.Fatalf("expected 6h fields to be nil for legacy parquet, got fc6=%v obs6=%v peak6=%v", got.Fc6hMM, got.Obs6hMM, got.Peak6hMM)
	}
}
