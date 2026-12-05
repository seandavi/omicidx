"""Configuration for omicidx-prefect.

Mirrors the three Dagster resources (OmicidxStorage, DuckDBResource,
PostgresResource) as a single pydantic-settings object plus per-domain
helper functions. Prefect flows pull these from module scope rather than
injecting them as resource parameters.
"""

import os
import tempfile
from datetime import UTC
from functools import lru_cache
from urllib.parse import urlparse

import duckdb
from cdsci.lake.config import Settings as LakeSettings
from cdsci.lake.connect import lake_connect
from cdsci.publish.upload import r2_filesystem
from pydantic_settings import BaseSettings, SettingsConfigDict
from upath import UPath


class Settings(BaseSettings):
    """Environment-backed configuration.

    Env var names match the Dagster setup so the same .env works for
    both packages during transition.
    """

    publish_root: str
    s3_access_key_id: str
    s3_secret_access_key: str
    s3_endpoint: str
    s3_region: str = "auto"
    s3_url_style: str = "path"
    ducklake_uri: str | None = None
    ducklake_data_path: str | None = None
    # Public Parquet export (reverse-ETL target; ADR-0004). The dedicated
    # public bucket, separate from PUBLISH_ROOT (raw) and cdsci-lake (lake).
    public_parquet_root: str | None = None  # e.g. r2://data-omicidx
    public_parquet_https_base: str | None = (
        None  # e.g. https://data.omicidx.cancerdatasci.org
    )
    # Dated bundles are a bounded window, pruned by parquet-export: keep the
    # newest N dated folders, plus the newest folder of each of the newest M
    # ISO weeks (#258). Nothing but crawlers read a folder older than a week;
    # the HF monthly releases are the long-term archive. B′ later opens this
    # dial (or drops pruning) for retained-snapshot time travel.
    public_bundle_keep_daily: int = 7
    public_bundle_keep_weekly: int = 5
    # Write token for the monthly HuggingFace release (flows/hf_release.py).
    hf_token: str | None = None
    # HF dataset the monthly release goes to (#224).
    hf_repo_id: str = "seandavis/omicidx"
    # DuckDB's default memory_limit is 80% of RAM (~400 GB on onclappc02).
    # The biosample merge used ~260 GB of it on 2026-12-05, pushed the host
    # into swap and froze it for 20 minutes. Capped so DuckDB spills to
    # temp_directory (default: tempfile.gettempdir(), i.e. TMPDIR) instead.
    duckdb_memory_limit: str = "150GB"
    duckdb_temp_directory: str | None = None

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        case_sensitive=False,
        extra="ignore",
    )


@lru_cache(maxsize=1)
def settings() -> Settings:
    return Settings()


# ---------------------------------------------------------------------------
# Storage helpers (ports OmicidxStorage)
# ---------------------------------------------------------------------------


def storage_options() -> dict:
    s = settings()
    return {
        "key": s.s3_access_key_id,
        "secret": s.s3_secret_access_key,
        "endpoint_url": s.s3_endpoint,
        "client_kwargs": {"region_name": s.s3_region},
    }


def get_upath(*parts: str) -> UPath:
    """Build a UPath under the publish root (for fsspec/UPath operations)."""
    # UPath has no r2 filesystem; construct with s3:// (same trick as the
    # public helpers). PUBLISH_ROOT may be given as r2:// or s3://.
    root_s3 = settings().publish_root.replace("r2://", "s3://", 1)
    return UPath(root_s3, *parts, **storage_options())


def get_duckdb_path(*parts: str) -> str:
    """Build an r2:// path for use in DuckDB SQL with the r2 secret."""
    root_s3 = settings().publish_root.replace("r2://", "s3://", 1)
    upath = UPath(root_s3, *parts)
    return str(upath).replace("s3://", "r2://", 1)


def publish_date() -> str:
    """Today's publish date (UTC), the `v{date}` dated-folder stamp."""
    from datetime import datetime

    return datetime.now(UTC).strftime("%Y-%m-%d")


def get_public_upath(*parts: str) -> UPath:
    """UPath under the public parquet root (fsspec ops: listdir, download).

    Same account-scoped R2 credentials as the lake; the HF release reads a
    dated folder back through it.
    """
    root = settings().public_parquet_root
    if not root:
        raise RuntimeError("PUBLIC_PARQUET_ROOT is not set")
    root_s3 = root.replace("r2://", "s3://", 1)
    return UPath(root_s3, *parts, **storage_options())


def public_bucket() -> str:
    """The public bucket name (``r2://data-omicidx`` -> ``data-omicidx``)."""
    root = settings().public_parquet_root
    if not root:
        raise RuntimeError("PUBLIC_PARQUET_ROOT is not set")
    return root.split("://", 1)[-1].strip("/")


def _r2_account_id() -> str:
    s = settings()
    return (urlparse(s.s3_endpoint).netloc or s.s3_endpoint).split(".")[0]


def get_public_filesystem():
    """pyarrow S3 filesystem on the R2 account, for ``cdsci.publish.upload``."""
    s = settings()
    return r2_filesystem(_r2_account_id(), s.s3_access_key_id, s.s3_secret_access_key)


# ---------------------------------------------------------------------------
# DuckDB helpers (ports DuckDBResource)
# ---------------------------------------------------------------------------


def _q(value: str) -> str:
    return value.replace("'", "''")


def limit_resources(con: duckdb.DuckDBPyConnection) -> duckdb.DuckDBPyConnection:
    """Cap DuckDB's memory and point its spill files at big scratch space.

    ponytail: only covers connections opened here; cdsci-lake/publish's own
    duckdb.connect() calls are bounded by the systemd unit's MemoryMax.
    """
    s = settings()
    temp_dir = s.duckdb_temp_directory or tempfile.gettempdir()
    con.execute(f"SET memory_limit = '{_q(s.duckdb_memory_limit)}'")
    con.execute(f"SET temp_directory = '{_q(temp_dir)}'")
    return con


def get_duckdb_connection(database: str = ":memory:") -> duckdb.DuckDBPyConnection:
    """Create a DuckDB connection with the R2 secret pre-loaded.

    Point `secret_directory` at a dedicated, app-owned path instead of the
    default `~/.duckdb/stored_secrets`. The flow only ever creates
    TEMPORARY (in-memory) r2/pg_main/lake secrets, so this directory stays
    empty — which sidesteps two failures caused by a stale persistent
    `pg_main` secret left in the default store by interactive catalog
    bootstrap:

    - DuckLake ATTACH: "Ambiguity detected for secret name 'pg_main',
      secret occurs in multiple storage backends" (temp + persistent).
    - Postgres ATTACH: "Unknown secret storage found: 'local_file'" — the
      postgres secret scan reads the persisted file's storage tag.

    An isolated empty directory means neither stale file is ever seen, so
    persistent secrets can stay enabled (disabling them is the wrong lever
    — it still scans the file and throws the local_file error).
    """
    s = settings()
    secret_dir = os.path.join(tempfile.gettempdir(), "omicidx-duckdb-secrets")
    os.makedirs(secret_dir, exist_ok=True)
    con = limit_resources(
        duckdb.connect(database, config={"secret_directory": secret_dir})
    )
    con.execute("INSTALL httpfs; LOAD httpfs;")
    con.execute("SET http_retries = 8;")
    con.execute("SET http_retry_wait_ms = 1000;")
    con.execute("SET http_retry_backoff = 2.0;")
    con.execute("SET http_keep_alive = true;")

    account_id = _r2_account_id()
    sql = f"""
    CREATE OR REPLACE SECRET r2 (
        TYPE r2,
        KEY_ID '{_q(s.s3_access_key_id)}',
        SECRET '{_q(s.s3_secret_access_key)}',
        ACCOUNT_ID '{_q(account_id)}'
    );"""
    con.execute(sql)
    return con


def _parse_libpq(uri: str) -> dict[str, str]:
    """Parse a `postgres:key=val key=val ...` connection string.

    Mirrors the libpq-style string stored in DUCKLAKE_URI. Returns a dict
    keyed by the libpq keyword (host, port, dbname, user, password).
    """
    body = uri.split(":", 1)[1] if uri.startswith("postgres:") else uri
    params: dict[str, str] = {}
    for token in body.split():
        if "=" not in token:
            raise ValueError(f"Malformed DUCKLAKE_URI token: {token!r}")
        key, value = token.split("=", 1)
        params[key.strip().lower()] = value.strip()
    for required in ("host", "dbname", "user"):
        if required not in params:
            raise ValueError(f"DUCKLAKE_URI missing required key: {required!r}")
    return params


def get_ducklake_connection() -> duckdb.DuckDBPyConnection:
    """Attach the DuckLake catalog as `lake` and return the connection.

    Builds the three secrets the catalog needs as TEMPORARY (session)
    secrets so the flow is self-contained in any fresh worker:

    - `r2`      — R2 data access (created by get_duckdb_connection)
    - `pg_main` — postgres catalog metadata store (db `lake`)
    - `lake`    — the ducklake secret tying metadata + data_path together

    The catalog's own stored data_path governs existing tables; the
    DATA_PATH below only matters for first-time catalog init. The
    `cdsci-lake` bucket is ducklake-controlled exclusively — raw inputs
    are read from PUBLISH_ROOT (a different bucket), never written here.
    """
    s = settings()
    if not s.ducklake_uri:
        raise RuntimeError("DUCKLAKE_URI is not set")
    if not s.ducklake_data_path:
        raise RuntimeError("DUCKLAKE_DATA_PATH is not set")
    pg = _parse_libpq(s.ducklake_uri)

    con = get_duckdb_connection()  # httpfs + r2 secret already loaded
    con.execute("INSTALL ducklake; LOAD ducklake;")
    con.execute("INSTALL postgres; LOAD postgres;")
    con.execute(f"""
        CREATE OR REPLACE SECRET pg_main (
            TYPE postgres,
            HOST '{_q(pg["host"])}',
            PORT {int(pg.get("port", "5432"))},
            DATABASE '{_q(pg["dbname"])}',
            USER '{_q(pg["user"])}',
            PASSWORD '{_q(pg.get("password", ""))}'
        );""")
    con.execute(f"""
        CREATE OR REPLACE SECRET lake (
            TYPE ducklake,
            METADATA_PATH '',
            DATA_PATH '{_q(s.ducklake_data_path)}',
            METADATA_PARAMETERS MAP {{'TYPE': 'postgres', 'SECRET': 'pg_main'}}
        );""")
    con.execute("ATTACH 'ducklake:lake'")
    return con


# ---------------------------------------------------------------------------
# cdsci-lake write path (ADR-0005; replaces get_ducklake_connection in Pass B)
# ---------------------------------------------------------------------------


def _lake_settings() -> LakeSettings:
    """Build a cdsci-lake Settings explicitly from omicidx's own Settings.

    cdsci-lake's Settings reads a `CU_OPENALEX_`-prefixed env, which omicidx
    does not set — so we construct it in code (postgres backend, env creds)
    from DUCKLAKE_URI + the S3/R2 settings, never via cdsci-lake's env.
    """
    s = settings()
    if not s.ducklake_uri:
        raise RuntimeError("DUCKLAKE_URI is not set")
    pg = _parse_libpq(s.ducklake_uri)  # host/dbname/user[/password/port]
    return LakeSettings(
        lake_backend="postgres",
        cred_source="env",
        r2_access_key_id=s.s3_access_key_id,
        r2_secret_access_key=s.s3_secret_access_key,
        r2_account_id=_r2_account_id(),
        lake_pg_host=pg["host"],
        lake_pg_port=int(pg.get("port", "5432")),
        lake_pg_dbname=pg["dbname"],
        lake_pg_user=pg["user"],
        lake_pg_password=pg.get("password", ""),
    )


def get_lake_connection(read_only: bool = False) -> duckdb.DuckDBPyConnection:
    """Connection to the shared lake via cdsci-lake (write-mode unless read_only).

    Replaces `get_ducklake_connection` for converted loaders. Attaches the
    lake as `lake` and the operational ledger as `ops` (run history +
    watermarks).
    """
    return limit_resources(lake_connect(_lake_settings(), read_only=read_only))
