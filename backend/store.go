package main

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"time"

	"cloud.google.com/go/storage"
	"golang.org/x/sync/singleflight"
)

var ErrNotFound = errors.New("object not found")

type ObjectStore interface {
	ReadObject(ctx context.Context, bucket, object string) ([]byte, error)
}

type GCSStore struct {
	client *storage.Client
}

func NewGCSStore(ctx context.Context) (*GCSStore, error) {
	client, err := storage.NewClient(ctx)
	if err != nil {
		return nil, fmt.Errorf("init gcs client: %w", err)
	}
	return &GCSStore{client: client}, nil
}

func (s *GCSStore) Close() error {
	return s.client.Close()
}

func (s *GCSStore) ReadObject(ctx context.Context, bucket, object string) ([]byte, error) {
	rc, err := s.client.Bucket(bucket).Object(object).NewReader(ctx)
	if err != nil {
		if errors.Is(err, storage.ErrObjectNotExist) {
			return nil, ErrNotFound
		}
		return nil, fmt.Errorf("open gs://%s/%s: %w", bucket, object, err)
	}
	defer rc.Close()

	data, err := io.ReadAll(rc)
	if err != nil {
		return nil, fmt.Errorf("read gs://%s/%s: %w", bucket, object, err)
	}
	return data, nil
}

type summaryMeta struct {
	ObsLatestTS      *string `json:"obs_latest_ts"`
	ForecastRunTime  *string `json:"forecast_run_time"`
	ForecastHorizonH *int    `json:"forecast_horizon_h,omitempty"`
}

type liveData struct {
	fetchedAt        time.Time
	obsLatestTS      *string
	forecastRunTime  *string
	forecastHorizonH *int
	summaryGzip      []byte
	basinsByLevel    map[int][]BasinMetric
	defaultLevelGzip map[int][]byte
}

type FloodService struct {
	cfg    Config
	store  ObjectStore
	logger *slog.Logger
	now    func() time.Time

	geomMu   sync.RWMutex
	geomGzip map[int][]byte
	geomSF   singleflight.Group

	liveMu sync.RWMutex
	live   *liveData
	liveSF singleflight.Group

	vigiMu   sync.RWMutex
	vigiAt   time.Time
	vigiGzip []byte
	vigiSF   singleflight.Group
}

func NewFloodService(cfg Config, store ObjectStore, logger *slog.Logger) *FloodService {
	if logger == nil {
		logger = slog.Default()
	}
	return &FloodService{
		cfg:      cfg,
		store:    store,
		logger:   logger,
		now:      time.Now,
		geomGzip: make(map[int][]byte, 3),
	}
}

func gzipBytes(raw []byte) ([]byte, error) {
	var buf bytes.Buffer
	gw, err := gzip.NewWriterLevel(&buf, gzip.BestSpeed)
	if err != nil {
		return nil, err
	}
	if _, err := gw.Write(raw); err != nil {
		_ = gw.Close()
		return nil, err
	}
	if err := gw.Close(); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

func (s *FloodService) GetGeometryGzip(ctx context.Context, level int) ([]byte, error) {
	if level < 7 || level > 9 {
		return nil, fmt.Errorf("invalid level %d", level)
	}

	s.geomMu.RLock()
	if gz, ok := s.geomGzip[level]; ok {
		s.geomMu.RUnlock()
		return gz, nil
	}
	s.geomMu.RUnlock()

	key := fmt.Sprintf("geom-%d", level)
	res, err, _ := s.geomSF.Do(key, func() (any, error) {
		s.geomMu.RLock()
		if gz, ok := s.geomGzip[level]; ok {
			s.geomMu.RUnlock()
			return gz, nil
		}
		s.geomMu.RUnlock()

		fname := fmt.Sprintf("hybas_eu_lev%02d_simplified.geojson", level)
		cachePath := filepath.Join(s.cfg.CacheDir, fname+".gz")

		if diskBytes, err := os.ReadFile(cachePath); err == nil && len(diskBytes) > 0 {
			s.geomMu.Lock()
			s.geomGzip[level] = diskBytes
			s.geomMu.Unlock()
			return diskBytes, nil
		}

		objPath := fmt.Sprintf("%s/%s", s.cfg.RefPrefix, fname)
		start := time.Now()
		raw, err := s.store.ReadObject(ctx, s.cfg.RefBucket, objPath)
		if err != nil {
			return nil, err
		}

		gz, err := gzipBytes(raw)
		if err != nil {
			return nil, fmt.Errorf("gzip geometry: %w", err)
		}

		s.logger.Info("loaded reference geometry from GCS",
			"level", level,
			"raw_bytes", len(raw),
			"gzip_bytes", len(gz),
			"duration_ms", time.Since(start).Milliseconds(),
		)

		// Best-effort disk cache for quick reuse within the container lifecycle.
		if s.cfg.CacheDir != "" {
			if err := os.MkdirAll(s.cfg.CacheDir, 0o755); err == nil {
				tmpPath := cachePath + ".tmp"
				if err := os.WriteFile(tmpPath, gz, 0o644); err == nil {
					_ = os.Rename(tmpPath, cachePath)
				}
			}
		}

		s.geomMu.Lock()
		s.geomGzip[level] = gz
		s.geomMu.Unlock()
		return gz, nil
	})
	if err != nil {
		return nil, err
	}
	return res.([]byte), nil
}

func (s *FloodService) getLiveData(ctx context.Context) (*liveData, error) {
	s.liveMu.RLock()
	cached := s.live
	s.liveMu.RUnlock()

	if cached != nil && s.now().Sub(cached.fetchedAt) < s.cfg.LiveTTL {
		return cached, nil
	}

	res, err, _ := s.liveSF.Do("live", func() (any, error) {
		s.liveMu.RLock()
		current := s.live
		s.liveMu.RUnlock()
		if current != nil && s.now().Sub(current.fetchedAt) < s.cfg.LiveTTL {
			return current, nil
		}

		start := time.Now()
		summaryObj := fmt.Sprintf("%s/flood_basins_summary.json", s.cfg.LivePrefix)
		parquetObj := fmt.Sprintf("%s/flood_basins.parquet", s.cfg.LivePrefix)

		var (
			summaryRaw []byte
			parquetRaw []byte
			summaryErr error
			parquetErr error
			wg         sync.WaitGroup
		)
		wg.Add(2)
		go func() {
			defer wg.Done()
			summaryRaw, summaryErr = s.store.ReadObject(ctx, s.cfg.LiveBucket, summaryObj)
		}()
		go func() {
			defer wg.Done()
			parquetRaw, parquetErr = s.store.ReadObject(ctx, s.cfg.LiveBucket, parquetObj)
		}()
		wg.Wait()

		if summaryErr != nil || parquetErr != nil {
			err := summaryErr
			if err == nil {
				err = parquetErr
			}
			if current != nil {
				s.logger.Warn("live refresh failed, serving stale cache", "error", err)
				return current, nil
			}
			return nil, err
		}

		var meta summaryMeta
		if err := json.Unmarshal(summaryRaw, &meta); err != nil {
			if current != nil {
				s.logger.Warn("failed to parse live summary JSON, serving stale cache", "error", err)
				return current, nil
			}
			return nil, fmt.Errorf("parse summary json: %w", err)
		}

		basinsByLevel, err := parseBasinsParquet(parquetRaw)
		if err != nil {
			if current != nil {
				s.logger.Warn("failed to parse live parquet, serving stale cache", "error", err)
				return current, nil
			}
			return nil, err
		}

		summaryGzip, err := gzipBytes(summaryRaw)
		if err != nil {
			return nil, fmt.Errorf("gzip summary: %w", err)
		}

		defaultLevelGzip := make(map[int][]byte, 3)
		for _, lvl := range []int{7, 8, 9} {
			payload, err := encodeBasinsResponseGzip(lvl, meta.ObsLatestTS, meta.ForecastRunTime, meta.ForecastHorizonH, basinsByLevel[lvl], 0)
			if err != nil {
				return nil, fmt.Errorf("pre-encode level %d: %w", lvl, err)
			}
			defaultLevelGzip[lvl] = payload
		}

		next := &liveData{
			fetchedAt:        s.now(),
			obsLatestTS:      meta.ObsLatestTS,
			forecastRunTime:  meta.ForecastRunTime,
			forecastHorizonH: meta.ForecastHorizonH,
			summaryGzip:      summaryGzip,
			basinsByLevel:    basinsByLevel,
			defaultLevelGzip: defaultLevelGzip,
		}

		s.logger.Info("refreshed live flood data from GCS",
			"lev7", len(basinsByLevel[7]),
			"lev8", len(basinsByLevel[8]),
			"lev9", len(basinsByLevel[9]),
			"duration_ms", time.Since(start).Milliseconds(),
		)

		s.liveMu.Lock()
		s.live = next
		s.liveMu.Unlock()
		return next, nil
	})
	if err != nil {
		return nil, err
	}
	return res.(*liveData), nil
}

func encodeBasinsResponseGzip(level int, obsLatestTS, forecastRunTime *string, forecastHorizonH *int, rows []BasinMetric, minRatio float64) ([]byte, error) {
	byID := make(map[string]BasinMetric, len(rows))
	for _, r := range rows {
		if minRatio > 0 {
			if r.MaxRatio == nil || float64(*r.MaxRatio) < minRatio {
				continue
			}
		}
		byID[strconv.FormatInt(r.HybasID, 10)] = r
	}

	resp := BasinsResponse{
		Level:            level,
		Count:            len(byID),
		ObsLatestTS:      obsLatestTS,
		ForecastRunTime:  forecastRunTime,
		ForecastHorizonH: forecastHorizonH,
		Basins:           byID,
	}

	raw, err := json.Marshal(resp)
	if err != nil {
		return nil, err
	}
	return gzipBytes(raw)
}

func (s *FloodService) GetLiveSummaryGzip(ctx context.Context) ([]byte, error) {
	live, err := s.getLiveData(ctx)
	if err != nil {
		return nil, err
	}
	return live.summaryGzip, nil
}

func (s *FloodService) GetLiveBasinsGzip(ctx context.Context, level int, minRatio float64) ([]byte, error) {
	if level < 7 || level > 9 {
		return nil, fmt.Errorf("invalid level %d", level)
	}
	live, err := s.getLiveData(ctx)
	if err != nil {
		return nil, err
	}
	if minRatio <= 0 {
		return live.defaultLevelGzip[level], nil
	}
	return encodeBasinsResponseGzip(level, live.obsLatestTS, live.forecastRunTime, live.forecastHorizonH, live.basinsByLevel[level], minRatio)
}

func (s *FloodService) GetVigicruesGzip(ctx context.Context) ([]byte, error) {
	s.vigiMu.RLock()
	cached := s.vigiGzip
	fetchedAt := s.vigiAt
	s.vigiMu.RUnlock()

	if cached != nil && s.now().Sub(fetchedAt) < s.cfg.VigicruesTTL {
		return cached, nil
	}

	res, err, _ := s.vigiSF.Do("vigicrues", func() (any, error) {
		s.vigiMu.RLock()
		cur := s.vigiGzip
		curAt := s.vigiAt
		s.vigiMu.RUnlock()
		if cur != nil && s.now().Sub(curAt) < s.cfg.VigicruesTTL {
			return cur, nil
		}

		objPath := fmt.Sprintf("%s/vigicrues.geojson", s.cfg.LivePrefix)
		start := time.Now()
		raw, err := s.store.ReadObject(ctx, s.cfg.LiveBucket, objPath)
		if err != nil {
			if cur != nil {
				s.logger.Warn("vigicrues refresh failed, serving stale cache", "error", err)
				return cur, nil
			}
			return nil, err
		}

		gz, err := gzipBytes(raw)
		if err != nil {
			return nil, fmt.Errorf("gzip vigicrues: %w", err)
		}

		s.logger.Info("refreshed vigicrues geojson from GCS",
			"raw_bytes", len(raw),
			"gzip_bytes", len(gz),
			"duration_ms", time.Since(start).Milliseconds(),
		)

		s.vigiMu.Lock()
		s.vigiGzip = gz
		s.vigiAt = s.now()
		s.vigiMu.Unlock()
		return gz, nil
	})
	if err != nil {
		return nil, err
	}
	return res.([]byte), nil
}
