# Thor Fact Store

Redis-compatible store for the facts of each domain: one JSON document per
domain under `thor:domain:{dn}`. Dragonfly is the only backend; the engine is
the sole writer.

## Requirements

- Docker
- Python 3.12+ and the `redis` client (via Poetry, or the local `.venv`)

## Start the store

```bash
docker compose up -d --wait
```

- Image pinned to `docker.dragonflydb.io/dragonflydb/dragonfly:v2.1.0`, port
  6379, healthcheck via the in-image `redis-cli`, `restart: unless-stopped`.
- `--dbfilename=` (empty) disables snapshot files the store is **not persistent**.
  `*.dfs` / `*.rdb` are gitignored as a safety net.

Stop / tail logs / status:

```bash
docker compose down
docker compose logs -f
docker compose ps
```

### Persistence is intentionally off

With snapshots disabled, Dragonfly lives purely in RAM and any restart —
`docker compose restart`, `down`/`up`, or a host reboot — starts from a clean
store. If in-flight domains ever need to survive restarts, mount a volume and
give Dragonfly a `--dbfilename` plus `--snapshot_cron`.

## Running the tests

The suite runs against the live Dragonfly on a dedicated test database —
`redis://localhost:6379/1` — flushed
before every test, so it never touches data on DB 0. Start Dragonfly first.

Full suite (25 tests), from this directory:

```bash
./.venv/bin/python -m unittest
./.venv/bin/python -m unittest -v
```

To run plain `python3 -m unittest ...` instead, activate the venv first —
`python3` otherwise means Ubuntu's system interpreter, which does not have
`redis` installed (and pip refuses system-wide installs on it):

```bash
source .venv/bin/activate
python3 -m unittest test_integration -v
```

By file:

```bash
./.venv/bin/python -m unittest test_store -v          # 20 unit tests
./.venv/bin/python -m unittest test_integration -v    # 5 integration scenarios
```

### Expected log noise

The suite deliberately exercises logging, so a green run is noisy. All of the
following are expected and indicate the corresponding test passed:

- `INFO` `Evicting stale domain: ...` — TTL eviction
- `WARNING` `Duplicate fact dropped: ...` — immutability guard
- `WARNING` `Evict refused: domain ... is 'running' ...` — eviction refuses non-terminal domains
- `ERROR` `Error in StaleDomainEvictor: simulated store failure`  — evictor resilience test

### Poetry virtualenv

```bash
poetry install --no-root
poetry run python -m unittest
```
