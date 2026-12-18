package main

import (
	"bytes"
	"fmt"
	"io"
	"math"

	"github.com/parquet-go/parquet-go"
)

// parquetBasinRow projects only the columns we serve from flood_basins.parquet.
type parquetBasinRow struct {
	Level            int8     `parquet:"level"`
	HybasID          int64    `parquet:"hybas_id"`
	ResponseTimeH    *float32 `parquet:"response_time_h,optional"`
	EstReturnPeriodY *float32 `parquet:"est_return_period_y,optional"`
	Obs1hMM          *float32 `parquet:"obs_1h_mm,optional"`
	Obs3hMM          *float32 `parquet:"obs_3h_mm,optional"`
	Obs6hMM          *float32 `parquet:"obs_6h_mm,optional"`
	Obs12hMM         *float32 `parquet:"obs_12h_mm,optional"`
	Fc1hMM           *float32 `parquet:"fc_1h_mm,optional"`
	Fc3hMM           *float32 `parquet:"fc_3h_mm,optional"`
	Fc6hMM           *float32 `parquet:"fc_6h_mm,optional"`
	Peak1hMM         *float32 `parquet:"peak_1h_mm,optional"`
	Peak3hMM         *float32 `parquet:"peak_3h_mm,optional"`
	Peak6hMM         *float32 `parquet:"peak_6h_mm,optional"`
	Total6hMM        *float32 `parquet:"total_6h_mm,optional"`
	Total12hMM       *float32 `parquet:"total_12h_mm,optional"`
	RL10Areal1h      *float32 `parquet:"rl10_areal_1h,optional"`
	RL10Areal3h      *float32 `parquet:"rl10_areal_3h,optional"`
	RL10Areal6h      *float32 `parquet:"rl10_areal_6h,optional"`
	RL10Areal12h     *float32 `parquet:"rl10_areal_12h,optional"`
	Ratio1h          *float32 `parquet:"ratio_1h,optional"`
	Ratio3h          *float32 `parquet:"ratio_3h,optional"`
	Ratio6h          *float32 `parquet:"ratio_6h,optional"`
	Ratio12h         *float32 `parquet:"ratio_12h,optional"`
	MaxRatio         *float32 `parquet:"max_ratio,optional"`
	AlertLevel       *int32   `parquet:"alert_level,optional"`
}

// BasinMetric matches the JSON payload returned per basin in /api/flood/basins.
type BasinMetric struct {
	HybasID          int64    `json:"hybas_id"`
	ResponseTimeH    *float32 `json:"response_time_h"`
	EstReturnPeriodY *float32 `json:"est_return_period_y"`
	Obs1hMM          *float32 `json:"obs_1h_mm"`
	Obs3hMM          *float32 `json:"obs_3h_mm"`
	Obs6hMM          *float32 `json:"obs_6h_mm"`
	Obs12hMM         *float32 `json:"obs_12h_mm"`
	Fc1hMM           *float32 `json:"fc_1h_mm"`
	Fc3hMM           *float32 `json:"fc_3h_mm"`
	Fc6hMM           *float32 `json:"fc_6h_mm"`
	Peak1hMM         *float32 `json:"peak_1h_mm"`
	Peak3hMM         *float32 `json:"peak_3h_mm"`
	Peak6hMM         *float32 `json:"peak_6h_mm"`
	Total6hMM        *float32 `json:"total_6h_mm"`
	Total12hMM       *float32 `json:"total_12h_mm"`
	RL10Areal1h      *float32 `json:"rl10_areal_1h"`
	RL10Areal3h      *float32 `json:"rl10_areal_3h"`
	RL10Areal6h      *float32 `json:"rl10_areal_6h"`
	RL10Areal12h     *float32 `json:"rl10_areal_12h"`
	Ratio1h          *float32 `json:"ratio_1h"`
	Ratio3h          *float32 `json:"ratio_3h"`
	Ratio6h          *float32 `json:"ratio_6h"`
	Ratio12h         *float32 `json:"ratio_12h"`
	MaxRatio         *float32 `json:"max_ratio"`
	AlertLevel       *int32   `json:"alert_level"`
}

type BasinsResponse struct {
	Level            int                    `json:"level"`
	Count            int                    `json:"count"`
	ObsLatestTS      *string                `json:"obs_latest_ts"`
	ForecastRunTime  *string                `json:"forecast_run_time"`
	ForecastHorizonH *int                   `json:"forecast_horizon_h,omitempty"`
	Basins           map[string]BasinMetric `json:"basins"`
}

func cleanFloat32(v *float32) *float32 {
	if v == nil {
		return nil
	}
	f := float64(*v)
	if math.IsNaN(f) || math.IsInf(f, 0) {
		return nil
	}
	val := *v
	return &val
}

func cleanInt32(v *int32) *int32 {
	if v == nil {
		return nil
	}
	val := *v
	return &val
}

// parseBasinsParquet reads flood_basins.parquet bytes and groups BasinMetrics by HydroSHEDS level (7, 8, 9).
func parseBasinsParquet(raw []byte) (map[int][]BasinMetric, error) {
	file, err := parquet.OpenFile(bytes.NewReader(raw), int64(len(raw)))
	if err != nil {
		return nil, fmt.Errorf("open parquet: %w", err)
	}

	reader := parquet.NewGenericReader[parquetBasinRow](file)
	defer reader.Close()

	byLevel := map[int][]BasinMetric{
		7: make([]BasinMetric, 0, 2500),
		8: make([]BasinMetric, 0, 8000),
		9: make([]BasinMetric, 0, 20000),
	}

	buf := make([]parquetBasinRow, 2048)
	for {
		n, readErr := reader.Read(buf)
		for i := 0; i < n; i++ {
			r := buf[i]
			lvl := int(r.Level)
			if lvl < 7 || lvl > 9 {
				continue
			}
			byLevel[lvl] = append(byLevel[lvl], BasinMetric{
				HybasID:          r.HybasID,
				ResponseTimeH:    cleanFloat32(r.ResponseTimeH),
				EstReturnPeriodY: cleanFloat32(r.EstReturnPeriodY),
				Obs1hMM:          cleanFloat32(r.Obs1hMM),
				Obs3hMM:          cleanFloat32(r.Obs3hMM),
				Obs6hMM:          cleanFloat32(r.Obs6hMM),
				Obs12hMM:         cleanFloat32(r.Obs12hMM),
				Fc1hMM:           cleanFloat32(r.Fc1hMM),
				Fc3hMM:           cleanFloat32(r.Fc3hMM),
				Fc6hMM:           cleanFloat32(r.Fc6hMM),
				Peak1hMM:         cleanFloat32(r.Peak1hMM),
				Peak3hMM:         cleanFloat32(r.Peak3hMM),
				Peak6hMM:         cleanFloat32(r.Peak6hMM),
				Total6hMM:        cleanFloat32(r.Total6hMM),
				Total12hMM:       cleanFloat32(r.Total12hMM),
				RL10Areal1h:      cleanFloat32(r.RL10Areal1h),
				RL10Areal3h:      cleanFloat32(r.RL10Areal3h),
				RL10Areal6h:      cleanFloat32(r.RL10Areal6h),
				RL10Areal12h:     cleanFloat32(r.RL10Areal12h),
				Ratio1h:          cleanFloat32(r.Ratio1h),
				Ratio3h:          cleanFloat32(r.Ratio3h),
				Ratio6h:          cleanFloat32(r.Ratio6h),
				Ratio12h:         cleanFloat32(r.Ratio12h),
				MaxRatio:         cleanFloat32(r.MaxRatio),
				AlertLevel:       cleanInt32(r.AlertLevel),
			})
		}
		if readErr == io.EOF {
			break
		}
		if readErr != nil {
			return nil, fmt.Errorf("read parquet rows: %w", readErr)
		}
	}

	return byLevel, nil
}
