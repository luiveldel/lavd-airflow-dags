# lavd-airflow-dags

Orquestador **Apache Airflow** y DAGs compartidos del VPS (https://airflow.luisvelazquez.app).

## Estructura

```
dags/
  andalucia_drought_monitor/   # ELT diario + mensual (sequía Andalucía)
  data_flight_pipeline/        # Pipeline de vuelos (+ utils)
config/
  setup_connections.sh         # Crea la conexión aws_default hacia MinIO
Dockerfile                     # Imagen Airflow 2.10.3 + Java/Spark + GDAL + uv
docker-compose.yaml            # Airflow (webserver, scheduler, triggerer, init) + Postgres metadata
pyproject.toml / uv.lock       # Dependencias Python (Airflow, flights, drought)
```

El código de producto (dbt, scripts, `spark_jobs`, `include`) **sigue en cada repo**:

- https://github.com/luiveldel/andalucia-drought-monitor
- https://github.com/luiveldel/data-flight-pipeline

## Montajes y redes

`docker-compose.yaml` monta los repos hermanos (configurables vía `FLIGHTS_PROJECT_DIR` y `AGRO_PROJECT_DIR`):

- `./dags` → `/opt/airflow/dags`
- `./config` → `/opt/airflow/config`
- `../data-flight-pipeline/{include,spark_jobs,dbt_transform,data}` → `/opt/airflow/...`
- `../andalucia-drought-monitor/{scripts,dbt_project}` → `/opt/airflow/...`

Redes externas a las que se conecta Airflow:

- `web_proxy`: proxy inverso de Caddy (`airflow.luisvelazquez.app` → `airflow-webserver:8080`)
- `data-flight-pipeline_default` (`flights_net`): acceso a `minio:9000` y `spark-master:7077`
- `docker_agro-network` (`agro_net`): acceso a `agro-postgres:5432` (**no** unir la metadatabase `postgres` de Airflow a esta red para evitar colisión DNS)

## Arranque

```bash
cp .env.example .env   # rellenar secretos
docker compose up -d --build
```

> En el VPS, un `docker-compose.override.yaml` (ignorado por git) enlaza `postgres-db-volume` al volumen existente `data-flight-pipeline_postgres-db-volume` (`external: true`) para conservar el historial de ejecuciones, variables y conexiones.

## Variables de entorno (DAGs de sequía)

| Variable | Ejemplo | Uso |
|----------|---------|-----|
| `POSTGRES_DWH_HOST` | `agro-postgres` | Host del DWH agro |
| `POSTGRES_DWH_PORT` | `5432` | Puerto |
| `POSTGRES_DWH_DB` | `agro_sequia` | Base |
| `POSTGRES_DWH_USER` | `dwh_user` | Rol dbt / ingest |
| `POSTGRES_DWH_PASSWORD` | *(secret)* | Password |
| `POSTGRES_DWH_SCHEMA` | `marts` | Schema por defecto en `profiles.yml` |
| `SIAR_API_KEY` | *(secret)* | API key SIAR |

El usuario `dwh_user` necesita `USAGE`/`CREATE` y ownership (o grants de escritura) en `raw`, `staging`, `intermediate` y `marts` (ver `docker/grant-dwh-write.sql` en el repo agro).

## Variables y conexiones (DAG de vuelos)

| Tipo | Nombre | Por defecto | Uso |
|------|--------|-------------|-----|
| Env var | `MINIO_ENDPOINT` | `http://minio:9000` | Endpoint S3A para Spark |
| Env var | `MINIO_ACCESS_KEY` | *(requerida)* | Access key MinIO (Spark) |
| Env var | `MINIO_SECRET_KEY` | *(requerida)* | Secret key MinIO (Spark) |
| Env var | `AWS_CONN_ID` | `aws_default` | Connection Airflow para operadores/sensores S3 |
| Env var | `DAG_OWNER` | `lavelazquezd@proton.me` | Owner del DAG |
| Airflow Var | `s3_bucket` | `flights-data-lake` | Bucket MinIO |
| Airflow Var | `local_raw_path` | `/opt/airflow/data/raw` | Ruta local raw |
| Airflow Var | `max_pages` | `1` | Páginas máximas de AviationStack |
| Airflow Var | `spark_executor_memory` | `2g` | Memoria driver Spark (`--driver-memory` en `local[4]`) |

## Actualizar

```bash
cd ~/lavd-airflow-dags && git pull
# Airflow recarga DAGs solo; si cambian dependencias o compose:
docker compose up -d --build
```
