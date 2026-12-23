"""Regression test for the external bundle's read contract (ADR-0004 β, #203).

The bundle's ``omicidx.duckdb`` is nothing but views over the public Parquet by
absolute URL, so an **anonymous, credential-free** client can open it and query
base tables and marts over plain HTTP range requests. ``build_bundle`` builds
that file (through ``cdsci.publish``) beside the Parquet it points at.

This proves the contract offline: build the bundle from a throwaway in-memory
``lake``, serve the folder over local HTTP (standing in for the Cloudflare
Worker, which is just an HTTPS range server), and query it from a fresh DuckDB
with NO credentials. No R2, no lake, no credentials. It also pins omicidx's
public layout (base tables at the top level, marts under ``sradb/`` and
``geometadb/``) and the manifest's two field sets (shared + omicidx).
"""

import functools
import http.server
import json
import re
import socketserver
import threading
from types import SimpleNamespace

import duckdb
import pytest
from cdsci.publish import manifest_schema
from omicidx.prefect.flows import publish_bundle
from omicidx.prefect.flows.publish_bundle import (
    DB_FILE,
    build_bundle,
    bundle_path,
    bundle_tables,
)


def _fake_lake(rows: int) -> duckdb.DuckDBPyConnection:
    """Every published source table, ``rows`` rows each, under an attached ``lake``."""
    con = duckdb.connect()
    con.execute("ATTACH ':memory:' AS lake")
    for _schema, _table, sql in bundle_tables():
        m = re.fullmatch(r"SELECT \* FROM lake\.(\w+)\.(\w+)(?: ORDER BY (.+))?", sql)
        assert m, sql
        schema, table, order_by = m.groups()
        # A sibling's sort keys exist as columns so its ORDER BY binds.
        keys = "".join(
            f", 'x' AS {k.strip()}" for k in (order_by or "").split(",") if k
        )
        con.execute(f"CREATE SCHEMA IF NOT EXISTS lake.{schema}")
        con.execute(
            f"CREATE TABLE lake.{schema}.{table} AS "
            f"SELECT range AS id{keys} FROM range({rows})"
        )
    return con


@pytest.fixture
def served(tmp_path, monkeypatch):
    """``tmp_path`` over local HTTP as PUBLIC_PARQUET_HTTPS_BASE; yields the base URL."""
    handler = functools.partial(
        http.server.SimpleHTTPRequestHandler, directory=str(tmp_path)
    )
    httpd = socketserver.TCPServer(("127.0.0.1", 0), handler)
    threading.Thread(target=httpd.serve_forever, daemon=True).start()
    base = f"http://127.0.0.1:{httpd.server_address[1]}"
    monkeypatch.setattr(
        publish_bundle,
        "settings",
        lambda: SimpleNamespace(public_parquet_https_base=base),
    )
    monkeypatch.setattr(publish_bundle, "_raw_partition_counts", lambda: {"geo": 2})
    yield base
    httpd.shutdown()


def test_bundle_layout_manifest_and_anonymous_read(tmp_path, served):
    folder = tmp_path / "latest"
    manifest = build_bundle(folder, _fake_lake(500))

    # Public layout: base tables at the top level, marts under <schema>/.
    assert (folder / "sra_runs.parquet").exists()
    assert (folder / "sradb" / "run.parquet").exists()
    # Sibling tables sit at the top level next to their parent (#264).
    assert (folder / "sra_samples__attributes.parquet").exists()
    assert (folder / "biosamples__attribute_recs.parquet").exists()
    assert not (folder / "main").exists()
    assert {t["path"] for t in manifest["tables"]} == {
        bundle_path(s, t) for s, t, _ in bundle_tables()
    }
    views = (folder / "views.sql").read_text()
    assert f"{served}/latest/sra_runs.parquet" in views
    assert f"{served}/latest/sradb/run.parquet" in views
    assert (
        f"{served}/latest/geometadb/gse.parquet" in (folder / "restore.sql").read_text()
    )

    # manifest.json: the shared contract plus omicidx's own fields.
    written = json.loads((folder / "manifest.json").read_text())
    assert written == manifest
    assert set(manifest_schema()["required"]) <= set(written)
    assert written["publish_date"] == written["release"]
    assert written["dated_path"] == f"v{written['release']}/"
    assert written["transform_sha"] == written["git_sha"]
    assert written["raw_partition_counts"] == {"geo": 2}
    assert "lake_snapshot_id" in written
    assert all(t["row_count"] == 500 for t in written["tables"])
    assert all(
        {"schema", "table", "row_count", "path", "sha256", "columns"} <= set(t)
        for t in written["tables"]
    )
    # The data dictionary page (docs/data-dictionary.qmd, #130) reads these.
    assert {"release", "tables"} <= set(written)
    assert all(
        "comment" in t and t["columns"] and {"name", "type", "doc"} <= set(c)
        for t in written["tables"]
        for c in t["columns"]
    )

    # croissant.json (#269): one file + record set per table, URLs in this folder.
    doc = json.loads((folder / "croissant.json").read_text())
    assert doc["conformsTo"] == "http://mlcommons.org/croissant/1.1"
    assert doc["version"] == written["release"]
    assert {f["contentUrl"] for f in doc["distribution"]} == {
        f"{served}/latest/{t['path']}" for t in written["tables"]
    }
    assert len(doc["recordSet"]) == len(written["tables"])

    # Anonymous client: fresh connection, NO secrets, read-only open.
    client = duckdb.connect(str(folder / DB_FILE), read_only=True)
    try:
        client.execute("LOAD httpfs")
        assert client.execute("SELECT count(*) FROM sra_runs").fetchone()[0] == 500
        assert (
            client.execute("SELECT count(*) FROM sradb.run WHERE id >= 250").fetchone()[
                0
            ]
            == 250
        )
    except duckdb.Error as e:  # pragma: no cover - offline env only
        pytest.skip(f"httpfs unavailable offline: {e}")
    finally:
        client.close()

    # restore.sql materializes a local copy and checks it against manifest.json.
    local = duckdb.connect(str(tmp_path / "restored.duckdb"))
    local.execute((folder / "restore.sql").read_text())
    assert local.execute("SELECT count(*) FROM sradb.run").fetchone()[0] == 500
    assert local.execute(
        "SELECT DISTINCT table_type FROM information_schema.tables"
    ).fetchall() == [("BASE TABLE",)]
    local.close()


def test_siblings_are_published_sorted_by_lookup_key():
    """#264: every attribute sibling's publish SELECT sorts by what readers filter on,
    so the row-group statistics let a remote reader skip the rest of the file."""
    siblings = {t: sql for _, t, sql in bundle_tables() if "__" in t}
    assert set(siblings) == {
        "sra_studies__attributes",
        "sra_samples__attributes",
        "sra_experiments__attributes",
        "sra_runs__attributes",
        "biosamples__attribute_recs",
    }
    for table, sql in siblings.items():
        view = table.replace("__", "_")
        assert sql.startswith(f"SELECT * FROM lake.stg.{view} ORDER BY "), sql
    assert siblings["sra_samples__attributes"].endswith("ORDER BY tag, value")
    assert siblings["biosamples__attribute_recs"].endswith(
        "ORDER BY harmonized_name, attribute_name, value"
    )


def test_pubmed_articles_is_not_published():
    """PubMed left the public release (#236); GEO/SRA keep their PMID columns."""
    assert all("pubmed" not in table for _, table, _ in bundle_tables())


def test_manifest_does_not_count_pubmed_raw():
    assert "pubmed" not in publish_bundle.RAW_NAMESPACES


def test_retention_is_seven_dailies_and_five_weeklies():
    """ADR-0007 (#258): the settings defaults the upload's keep_daily_weekly gets."""
    from omicidx.prefect.config import Settings

    assert Settings.model_fields["public_bundle_keep_daily"].default == 7
    assert Settings.model_fields["public_bundle_keep_weekly"].default == 5
