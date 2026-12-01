<p align="center">
  <a href="https://query.farm">
    <picture>
      <source media="(prefers-color-scheme: dark)" srcset="https://query.farm/media-kit/logo/wordmark-dark.svg">
      <img src="https://query.farm/media-kit/logo/wordmark-light.svg" alt="Query.Farm" width="300">
    </picture>
  </a>
</p>

<h1 align="center">Run Airbyte Source Connectors and Query Their Streams in DuckDB</h1>

<p align="center">
  <a href="https://github.com/Query-farm/vgi-airbyte/actions/workflows/ci.yml"><img src="https://github.com/Query-farm/vgi-airbyte/actions/workflows/ci.yml/badge.svg?branch=main" alt="CI"></a>
  <a href="https://github.com/Query-farm/vgi-airbyte/releases/latest"><img src="https://img.shields.io/github/v/release/Query-farm/vgi-airbyte?sort=semver&color=45632F" alt="Latest release"></a>
  <a href="https://query.farm/products/orchard/connectors/airbyte/"><img src="https://img.shields.io/badge/docs-Orchard-D9A441" alt="Documentation on Orchard"></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-0BSD-blue" alt="License: 0BSD"></a>
  <a href="https://query.farm/vgi/"><img src="https://query.farm/media-kit/shields/vgi-worker.svg" alt="vgi worker: query.farm" height="20"></a>
</p>

<p align="center"><b>vgi-airbyte</b> · a <a href="https://query.farm/vgi/">VGI</a> worker by <a href="https://query.farm">Query.Farm</a></p>

[Airbyte](https://airbyte.com) publishes about 600 source connectors. Most of them (over
500) are **declarative manifests**: a `manifest.yaml` that Airbyte's Python CDK turns into
a working connector. This worker runs them, or any other source that speaks the
[Airbyte protocol](https://docs.airbyte.com/understanding-airbyte/airbyte-protocol), from
DuckDB, and returns their streams as typed tables.

<p align="center">
  <a href="https://query.farm/products/orchard/connectors/airbyte/">
    <picture>
      <source media="(prefers-color-scheme: dark)" srcset="https://query.farm/media-kit/products/orchard/orchard-banner-dark.png">
      <img src="https://query.farm/media-kit/products/orchard/orchard-banner-light.png" alt="Documentation and hosting on Orchard: every function and table with runnable examples; run it yourself or let Query.Farm host it" width="640">
    </picture>
  </a>
</p>

## Quick start

```sql
SET allow_extension_repositories = 'allowed';

CREATE EXTENSION REPOSITORY IF NOT EXISTS query_farm
    WITH PREFIX 'https://duckdb-extensions.query.farm';

INSTALL vgi FROM query_farm;
LOAD vgi FROM query_farm;

ATTACH 'airbyte' AS airbyte (
  TYPE vgi,
  LOCATION 'uvx --from git+https://github.com/Query-farm/vgi-airbyte@v0.2.0 vgi-airbyte-worker'
);

-- How many registry connectors carry each license, and how many are
-- manifest-only
SELECT license, count(*) AS connectors,
  count(*) FILTER (WHERE manifest_only) AS manifest_only
FROM airbyte.main.connectors()
GROUP BY license
ORDER BY connectors DESC;

-- MIT-licensed declarative connectors that run without Docker or a license
-- acknowledgement
SELECT name, version, release_stage
FROM airbyte.main.connectors()
WHERE manifest_only AND license = 'MIT'
ORDER BY name;

-- The config fields source-pokeapi expects
SELECT p.name, p.type, p.required, p.secret
FROM (
  SELECT unnest(properties) AS p FROM airbyte.main.spec(
    'source-pokeapi',
    accept_license := 'ELv2'
  )
)
ORDER BY p.name;
```

## Documentation

- **[Orchard: Run Airbyte Source Connectors and Query Their Streams](https://query.farm/products/orchard/connectors/airbyte/)**: every function and table, with examples you can run, and setup for each way to run the worker (release binary, signed Docker image, or your own server).
- [Catalog reference](https://query.farm/products/orchard/connectors/airbyte/#catalog): the full list of functions and tables with their arguments and columns.
- [What is VGI?](https://query.farm/vgi/): the protocol that connects workers like this one to DuckDB.

<p align="center">
  <a href="https://query.farm/vgi/"><img src="https://query.farm/media-kit/products/vgi/vgi-logo.png" alt="VGI: Vector Gateway Interface" width="160"></a>
</p>

## Development

```sh
make check   # everything CI runs: lint, unit tests, SQL tests, metadata lint
```

## License

0BSD, see [LICENSE](LICENSE). Written by [Query.Farm](https://query.farm).

Copyright 2026 Query Farm LLC - https://query.farm
