# FloodNowcast Europe

Real-time European hydrological impact & flash-flood nowcasting backend (Go) & prototype MapLibre frontend combining:
- **FlashNet** convective nowcasting (0–3 h, 10-min cadence, ~1.3 km) & **OPERA** observed radar accumulations (−12 h)
- **HydroSHEDS / HydroBASINS** Europe (Levels 7, 8, 9)
- **Poschlod et al. (2021)** European 10-year sub-daily return levels + **De Michele et al. (2001)** IDAF areal reduction + **Gradex** scaling
- **Vigicrues** official French river vigilance overlay

## Run locally

Requires Go 1.26+ and Google Cloud Application Default Credentials (`gcloud auth application-default login` or `GOOGLE_APPLICATION_CREDENTIALS`) with read access to the GCS buckets:

```bash
./run.sh
```

Then open `http://localhost:8080` (or query the API directly from another frontend such as `meteolibre`).

## API endpoints

- `GET /` — Prototype MapLibre GL JS map (when `frontend/index.html` is present locally) or service status JSON on Cloud Run
- `GET /api/health` — Health check
- `GET /api/basins/geometry/{level}` — Cached simplified HydroBASINS GeoJSON (`7`, `8`, or `9`)
- `GET /api/flood/summary` — Live alert counts & active basins from GCS
- `GET /api/flood/basins?level=8&min_ratio=0` — Live basin metrics for a HydroSHEDS level
- `GET /api/vigicrues` — Official Vigicrues GeoJSON from GCS

## Deployment (GCP Cloud Run)

Pushes to `main` touching `backend/**` or `.github/workflows/deploy-backend.yml` run Go tests, build the multi-stage static Go container (`backend/Dockerfile`), push to Artifact Registry, and deploy `floodnowcast-backend` to Cloud Run (`europe-west3`, `--min-instances 0`, `--max-instances 3`) using the `GCP_CREDENTIALS` GitHub Actions secret.

Ensure the Cloud Run runtime service account has `roles/storage.objectViewer` on `generalinfos` and `inference_result_meteolibre_forecast`.
