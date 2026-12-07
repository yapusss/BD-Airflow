# CNBC Indonesia AI News Pipeline

This project is separate from `aiflow_template`. The pipeline stores extracted source records in PostgreSQL Bronze, normalizes/classifies them in Silver, analyzes selected articles in Gold, and creates report files. The configured Groq adapter is budget-gated; with `AI_DAILY_BUDGET_USD=0`, no paid AI request is sent.

## Prerequisites

- Docker Desktop with Docker Compose v2.
- At least 4 GB memory available to Docker for the Airflow Compose stack.
- Network access to CNBC Indonesia for live crawling.

## First-time local setup (PowerShell)

1. Copy `.env.example` to `.env`; for a new instance, generate `FERNET_KEY` by running `python keygen.py`. Retain existing DB credentials when PostgreSQL volumes already exist. The existing local `.env` is ignored by Git and must not be shared.
2. For a fresh database volume, set new strong Bronze/Silver/Gold passwords in `.env`. For existing volumes, the passwords must match the roles already initialized in those volumes.
3. Run `./setup.ps1`. It validates both Compose files, starts the three data databases, applies non-destructive `CREATE TABLE IF NOT EXISTS` schemas, optionally copies valid records from the legacy Bronze `articles` table without deleting it, builds the Airflow image, and starts Airflow.
4. Open `http://localhost:8080` and sign in with `_AIRFLOW_WWW_USER_USERNAME` / `_AIRFLOW_WWW_USER_PASSWORD` from `.env`. Unpause `cnbc_indonesia_pipeline` to activate its automatic schedule; you can still trigger it manually for testing.

The setup script never removes containers' named volumes. PostgreSQL initialization scripts only run on new volumes; the script explicitly reapplies the safe DDL for existing volumes. `result.json` is preserved and no longer controls deduplication. Airflow writes an export to `output/result.json` after Bronze insert succeeds.

## Pipeline tasks

`crawl_to_bronze (one mapped task per source) → export_bronze_json → preprocess_to_silver → analyze_to_gold → build_report`

- **Bronze:** raw title/content/date/tag/author and payload. Hash lookup happens before requesting an article page; the primary key and `ON CONFLICT DO NOTHING` protect against concurrent duplicates.
- **Silver:** versioned Unicode/text/date normalization and explainable AI keyword flag. Non-AI articles remain in Silver with `is_ai_relevant=false`.
- **Gold:** production VPS is configured for Groq API analysis with a USD 0.01 daily budget. Local keyword mock remains available for development only; reports identify the model source.
- **Report:** `output/analysis_report.json`, `output/topic_counts.csv`, and `output/analysis_overview.png` when matplotlib can render the chart.

## News sources

Sources are declared in `dags/script/sources.py`. Each `SourceSpec` carries the
host allowlist, listing URL template, article path pattern and DOM fallbacks for
one site; `dags/script/crawler.py` itself contains no site-specific knowledge.
Registered sources:

| Key | Site | Listing | Article path |
| --- | --- | --- | --- |
| `cnbc_indonesia` | CNBC Indonesia (all channels) | `{base}/indeks?page=N` | `/<channel>/<digits>-<n>-<n>/` |
| `cnn_indonesia` | CNN Indonesia Teknologi | `{base}/teknologi?page=N` | `/teknologi/<digits>-<n>-<n>/` |
| `detik_inet` | detikInet | `{base}/indeks?page=N` | `/<subchannel>/d-<id>/` |

Which listing a source uses is dictated by what the site actually paginates,
measured rather than assumed. CNBC's `/tech?page=N` and `/news?page=N` and CNN's
`/teknologi?page=N` all ignore the page parameter: page 400 returns page 1. CNBC
therefore walks the combined `/indeks`, which does paginate and covers every
channel its `article_path` accepts. CNN has no paginating teknologi-only index
(`/indeks` paginates but holds roughly one teknologi article per page), so it
keeps `/teknologi?page=N` and takes the 21 articles that page lists. A source
whose `listing_template` has no `{category}` placeholder is walked once even if
several categories are configured, so a leftover `CNBC_CATEGORY` cannot cause the
same pages to be fetched twice.

All three publish `NewsArticle` JSON-LD for title, date and author, but leave
`articleBody` empty, so the body is taken from `.detail__body-text`. They share
one CMS (Trans Media / CT Corp), which is why one extractor covers them.
`detik_inet` excludes the `fotoinet` and `detiktv` subchannels: those are photo
and video galleries with almost no body text.

Select sources with `NEWS_SOURCES` (comma separated keys). An unknown key fails
the DAG at parse time rather than crawling nothing. Volume is resolved per
setting as `SOURCE_<KEY>_<NAME>` -> `CRAWL_<NAME>` -> `CNBC_<NAME>` -> spec
default; `CNBC_CATEGORY` is still honoured, for `cnbc_indonesia` only.

The crawl task is mapped over the enabled sources, so each site gets its own
task instance, log and retries: an outlet that changes layout or blocks the
crawler cannot fail the other sources. `output/result.json` is written by a
single downstream task, never by the parallel crawl tasks.

### Adding a source

1. Add a `SourceSpec` to `SOURCES` in `dags/script/sources.py`.
2. Check `https://<host>/robots.txt` allows `User-agent: *` on the listing and
   article paths, and note any stance on AI use.
3. Add the key to `NEWS_SOURCES`.

No other file changes. The Bronze/Silver persistence gate accepts any host in a
registered spec and still rejects everything else, so an unrelated publisher
linked from a listing page cannot enter the warehouse.

### robots.txt

`RESPECT_ROBOTS` (default `true`) checks every listing and article URL, and a
site's `Crawl-delay` raises `CRAWL_DELAY` but never lowers it. robots.txt is
fetched with the crawler's own session: Python's `RobotFileParser.read()` uses
urllib's default User-Agent, which the Trans Media WAF answers with HTTP 403,
and the parser reads that as "everything disallowed". A 4xx, 5xx or network
error means no usable rules and is logged; an explicit `Disallow` is obeyed.

### Known limitation: source is not stored in Silver or Gold

`articles_raw.source` records the origin, but `articles_clean` and
`article_analysis` have no `source` column, so per-outlet comparison is not
available from Silver or Gold directly. The Tableau exporter works around this
by deriving `source` and `source_label` from the article URL, and
`manifest.json` reports `articles_by_source`. Adding the column to both layers
(plus a backfill to `cnbc_indonesia`) is the clean fix and is still pending.

## Jadwal crawling

DAG `cnbc_indonesia_pipeline` dijadwalkan berjalan setiap hari pada **00.00, 06.00, 12.00, dan 18.00 WIB** (`Asia/Jakarta`). Jadwal cron-nya `0 0,6,12,18 * * *`. `catchup=False` mencegah Airflow membuat run susulan untuk jadwal lama ketika scheduler sempat mati. DAG baru dapat dibuat dalam keadaan paused karena konfigurasi Airflow; unpause DAG di UI atau jalankan `docker compose exec airflow-worker airflow dags unpause cnbc_indonesia_pipeline` agar jadwal otomatis aktif. Trigger manual tetap tersedia. Deduplikasi URL mencegah berita yang sama diambil ulang sebagai data baru pada crawl berikutnya.

The Groq adapter uses the OpenAI-compatible Chat Completions endpoint and strict JSON schema output. API calls require `AI_ANALYSIS_MODE=api`, Groq credentials/model, a positive daily budget, and nonzero token prices. `.env.example` defaults to mock mode and a zero budget; the configured deployment uses API mode with a `$0.01` daily application budget. Articles stay pending for analysis when the budget guard defers a request. Configure input/output price per million tokens for the selected model. This project currently does not configure PostgreSQL WAL replication; replication is a separate optional infrastructure task, not a replacement for the Airflow data-layer tasks.

## Useful commands

```powershell
docker compose --env-file .env -f db/docker-compose.yaml ps
docker compose --env-file .env ps
docker compose --env-file .env logs --tail 100 airflow-scheduler airflow-worker
docker exec bronze psql -U $env:BRONZE_DB_USER -d $env:BRONZE_DB_NAME -c "SELECT count(*) FROM articles_raw"
```

Page discovery is unlimited by default (`CRAWL_PAGES=0`), but bounded by what the
run can consume rather than by how deep the archive goes. A walk stops at the
first of: `CRAWL_MAX_ARTICLES` articles not already in Bronze have been found;
`CRAWL_STALE_PAGES` (default 3) consecutive pages yield nothing new; the listing
stops responding; or `CRAWL_PAGE_CEILING` (default 2000). The stale-page guard is
what keeps a caught-up source cheap -- a paginating archive always has more
pages, so without it every run would page to the ceiling rediscovering articles
it already holds. Set `CRAWL_PAGES` to a positive number for an exact page cap,
and `CRAWL_MAX_ARTICLES` for how many discovered articles get their detail page
scraped (`0` = no cap). `metrics.pages_walked` and `metrics.stop_reasons` report
what each walk actually did. `output/result.json` is capped to the
`CNBC_EXPORT_LIMIT` most recently crawled articles (default 2000, `0` = whole
table) because the export task rebuilds the whole file in worker memory. Respect `CRAWL_DELAY`; HTTP 429/5xx retries are bounded. The crawler raises a task error when all category listing fetches fail instead of reporting a misleading successful zero-row run.

## Safe schema and legacy data

Canonical DDL lives under `db/init/`. Do not use destructive `DROP TABLE` scripts on an existing volume. The optional `db/migrations/001_import_legacy_articles.sql` is repeatable and retains the legacy table. Review duplicate/invalid legacy rows and take a backup before manual schema changes.

## Readiness checks

- `docker compose --env-file .env -f db/docker-compose.yaml config --quiet`
- `docker compose --env-file .env config --quiet`
- Confirm all three DB health checks pass and Airflow services are healthy.
- Trigger a small DAG run. Confirm Bronze has raw records, Silver has matching hashes and relevance flags, Gold has local analysis rows, and reports identify the sample size and local mock mode.
- Trigger the DAG again. Existing URLs must be skipped before article detail fetch; Bronze/Silver/Gold row counts must not increase for unchanged input.
- Inspect a non-AI article: it should exist in Bronze/Silver but not enter AI analysis.

The crawler's DOM selectors can need adjustment if CNBC changes its page layout or blocks requests. Review task logs and source URLs when extraction counts unexpectedly drop.

### Domain restriction and legacy cleanup

Bronze and Silver accept only absolute URLs whose hostname is listed in a registered `SourceSpec` (see "News sources"); originally that was `cnbcindonesia.com` and `www.cnbcindonesia.com` alone. Discovery, article detail extraction, and repository persistence all enforce this allowlist. This prevents an unrelated publisher linked from a CNBC page from being stored as CNBC. The optional legacy migration applies the same hostname restriction; its `source` label alone is not proof of the URL's publisher. On 18 November 2026, cleanup removed 96 legacy Gizmologi records from Bronze and Silver, 26 related Gold analyses, 13 jobs, and 14 errors. Backups are in `/home/yapuss/cnbc_backups/20261118T072453Z_{bronze,silver,gold}.dump`; `result.json` and reports were regenerated. `api_usage` retains its history. Final layer counts after mock cleanup: Bronze 139, Silver 139, Gold 17; every Gold row is `groq:openai/gpt-oss-20b`, and no external URL remains in Bronze or Silver. There are 43 API ledger rows totaling USD 0.014298; today's total is USD 0.004726, below the USD 0.01 cap. The report includes model counts so future mock/API mixtures are visible.

## Health checks

The pipeline's failure mode is not a crash, it is a successful run that wrote
nothing: a listing changes markup, every selector misses, Bronze gains zero
rows and every task reports success. `dags/script/health.py` exists to make
that state loud.

Per source, inside `crawl_to_bronze`, after Bronze has been written:

| Condition | Effect |
| --- | --- |
| listing returned fewer than `CRAWL_MIN_LINKS` (1) article links | fails that source only |
| more than `CRAWL_MAX_FAILURE_RATIO` (0.5) of article pages failed to extract, over at least `CRAWL_FAILURE_MIN_SAMPLE` (5) attempts | fails that source only |
| some article pages failed, or a walk hit the page ceiling | warning |

The ratio needs that sample floor: CNN routinely has only a couple of
genuinely new articles in a run, and two of them failing is 100%.

A final `pipeline_health` task reads all three layers and fails when a source
has produced nothing for `PIPELINE_STALE_HOURS` (48) or Silver has fallen
below `SILVER_MIN_COVERAGE` (0.9) of Bronze. It only warns on states that are
by design -- the daily AI budget being spent, articles awaiting analysis,
errors recorded in the last 24h -- because a check that fails on normal
operation gets ignored.

## Tests

Standard library `unittest`, so the suite runs unchanged inside the Airflow
worker image. Nothing touches the network or a database. See `tests/README.md`.

```bash
python -m unittest discover -s tests -t .                  # locally

docker run --rm --entrypoint python \
  -v "$PWD/tests:/opt/airflow/tests:ro" -v "$PWD/dags:/opt/airflow/dags:ro" \
  -w /opt/airflow cnbc-airflow:3.3.2 -m unittest discover -s tests -t .
```

The second form runs against the production image without touching the running
services. `tests/` is deliberately not copied into a live container: it is not
one of the bind-mounted directories, so it would vanish on the next
`--force-recreate`.

### Repeatedly failing analyses

`_validate_result` runs *after* the Groq request has been sent, billed and
recorded in `api_usage`. A rejected response therefore costs money and leaves
the article a candidate, so it would be paid for again on every later run while
occupying one of the `AI_MAX_ARTICLES_PER_RUN` slots.

`AI_MAX_PAID_ATTEMPTS` (default 2) caps that. The attempt count is derived from
`api_usage` rather than a counter column: that table already holds one row per
billed request, keyed by `content_hash` and tagged with `model_name` and
`prompt_version`. Three consequences worth knowing:

- The quarantine is per article *version*. A re-crawled or corrected body is a
  new `content_hash` and gets its own quota.
- It clears itself when `AI_MODEL` or `AI_PROMPT_VERSION` changes, which is
  exactly when a previously hopeless article deserves another try. No migration,
  no manual cleanup.
- Requests that failed with an HTTP error never reach `api_usage`, so they cost
  nothing and do not consume the quota.

The default is low because requests go out at `temperature: 0`. Re-sending
identical input to the same model and prompt version produces near-identical
output, so a third attempt mostly pays again for the same failure. Quarantined
articles are reported as a `pipeline_health` warning, never dropped silently.

## Notifications

The health guards decide *that* something is wrong; `dags/script/notify.py` is
how that leaves the machine. Without it a failure is a red task in the Airflow
UI, which is only loud if somebody is looking.

`on_failure_callback` is set in the DAG's `default_args`, so every task is
covered, including each mapped crawl instance. Two behaviours are deliberate:

- A message is sent only on a task's **last** attempt. A transient failure that
  succeeds on retry stays quiet. `TELEGRAM_NOTIFY_EVERY_ATTEMPT=true` overrides
  this. If the attempt counts cannot be read, it notifies: a missed alert is
  worse than a spare one.
- The notifier swallows its own exceptions. A dead bot, a wrong chat id or an
  unreachable Telegram logs a line and returns; it can never turn a warning
  into a second unrelated failure, nor fail the task it is reporting on.

The bot token sits in the request URL, so every log line that could carry it is
passed through a redaction step first -- `requests` puts the full URL in its
exception text, and a provider error body can echo it back.

Set up:

1. Message `@BotFather`, `/newbot`, keep the token.
2. Open the bot in Telegram and send it any message. A bot cannot start a
   conversation, so until you write to it first there is nothing to read.
3. On the server, `scripts/telegram_chat_id.sh` prints the chat ids the bot can
   see. It takes the token from `./.env`, an argument or `TELEGRAM_BOT_TOKEN`,
   hands the URL to curl on stdin so the token stays out of the process list,
   and never prints it:

```bash
./scripts/telegram_chat_id.sh                 # token read from ./.env
./scripts/telegram_chat_id.sh '123456:ABC...' # or passed explicitly
```

   It also reports the two things that usually make this look broken: a
   registered webhook, which keeps `getUpdates` permanently empty, and an
   empty update queue, since Telegram discards updates after 24 hours.

   A private chat id is positive and is your own user id. A group or
   supergroup id is negative. In a group with privacy mode on, a bot only sees
   commands addressed to it, so send `/start@your_bot_name`.

4. Write both into the VPS `.env` with `scripts/set_env_secret.sh`, which reads
   the value from stdin so it never appears in an argument list or in shell
   history, replaces any existing line for the same key, keeps mode 0600, and
   reports only the length:

```bash
printf '%s' '<token>'   | ./scripts/set_env_secret.sh TELEGRAM_BOT_TOKEN
printf '%s' '<chat id>' | ./scripts/set_env_secret.sh TELEGRAM_CHAT_ID
```

   From a laptop the value can be piped straight through, so it is never
   displayed at all:

```bash
pbpaste | ssh home-server 'cd /home/yapuss/cnbc_indonesia_crawler && \
  bash scripts/set_env_secret.sh TELEGRAM_BOT_TOKEN'
```

5. Recreate the Airflow services. `restart` is not enough: container
   environments are fixed at creation, and the compose file injects `.env`
   through `env_file`, so a new variable needs the container replaced.

```bash
docker compose --env-file .env -f docker-compose.yaml -f docker-compose.vps.yaml \
  up -d --no-deps --force-recreate airflow-scheduler airflow-dag-processor airflow-worker
```

Verify without waiting for a failure:

```bash
docker compose --env-file .env -f docker-compose.yaml -f docker-compose.vps.yaml \
  exec -T -w /opt/airflow/dags airflow-worker python -c \
  "from script.notify import send_telegram; print(send_telegram('test from the pipeline'))"
```

`TELEGRAM_NOTIFY_WARNINGS=true` additionally sends a digest when
`pipeline_health` is degraded rather than broken.

## Backups

`scripts/backup_databases.sh` dumps Bronze, Silver and Gold with `pg_dump -Fc`,
proves each dump is readable with `pg_restore --list`, writes the newest
timestamp to `cnbc_backups/LATEST` and keeps `RETENTION_DAYS` (14) dated sets.
`pg_dump` is read-only against the source databases.

Gold is the reason this exists: `article_analysis` rows were paid for at the
Groq API and cannot be regenerated for free, unlike Bronze and Silver which can
in part be re-crawled.

Installed as a cron job for `yapuss` at 19:30 UTC (02:30 WIB), between
scheduled DAG runs, wrapped in `flock` so two never overlap, logging to
`cnbc_backups/backup.log`.

The dumps sit on the same single NVMe as the databases, so they cover logical
loss -- a bad migration, an accidental `DROP`, a deleted Docker volume, table
corruption -- but not the loss of the host or its disk. The host has no second
disk, so an off-machine copy has to leave it. `scripts/pull_backups.sh`, run
from a laptop, copies the newest set over the Cloudflare tunnel and verifies it
byte-for-byte against the server before trusting it:

```bash
./scripts/pull_backups.sh            # newest set, into ~/cnbc_backups
./scripts/pull_backups.sh 20261127T073538Z   # a specific set
```

It never deletes anything; a set is about 2 MB.

Restoring one layer into a scratch database to check a dump:

```bash
docker exec gold psql -U "$GOLD_DB_USER" -d postgres -c "CREATE DATABASE restore_check"
docker exec -i gold pg_restore -U "$GOLD_DB_USER" -d restore_check --no-owner \
  < /home/yapuss/cnbc_backups/$(cat /home/yapuss/cnbc_backups/LATEST)/gold.dump
docker exec gold psql -U "$GOLD_DB_USER" -d restore_check -tAc "select count(*) from article_analysis"
```

## Model NLP lokal (shadow mode)

Pengganti analisis Groq yang berjalan di CPU worker, tanpa network dan tanpa biaya
per artikel (`dags/script/local_nlp.py`). Latar belakang dan keputusan: `HANDOFF_MODEL_NLP.md`.

| Output Gold | Sumber |
| --- | --- |
| `topics`, `sentiment` | IndoBERT multi-task hasil training Colab (`nlp-topic-sentiment-v1`); topik harus lolos `max(threshold, NLP_TOPIC_MIN_THRESHOLD)` |
| `entities` | model NER publik `cahya/bert-base-indonesian-NER` + gazetteer produk/event/UU + filter kata umum |
| `summary` | extractive: kalimat pembuka tanpa dateline |
| `needs_review` | confidence sentimen < `MODEL_CONFIDENCE_THRESHOLD` atau topik dekat threshold |

Mode:

- **Shadow** (`AI_ANALYSIS_MODE=api`, `AI_SHADOW_MODE=local_nlp`): task `analyze_shadow` menganalisis artikel yang sama ke baris Gold terpisah (`model_name=NLP_MODEL_NAME`). Laporan, health check, dan Tableau tetap membaca baris produksi saja; `analysis_report.json` → `shadow` berisi kesepakatan model lokal vs produksi. Task ini tidak pernah menggagalkan run.
- **Cutover**: `AI_ANALYSIS_MODE=local_nlp`. Groq tidak dipanggil; Tableau dan laporan otomatis membaca baris `nlp:`.
- **Rollback**: kembali ke `api`. Baris lama tidak tertimpa karena `model_name` bagian dari primary key.

Artefak model (tidak di git) di `./models`, di-mount read-only ke `/opt/airflow/models`:

```
models/
  nlp-topic-sentiment-v1/            # dari nlp-models-v1.zip (notebook training, Colab)
    encoder/  heads.pt  label_map.json  thresholds.json  inference_config.json
  cahya-bert-base-indonesian-NER/    # diunduh sekali
  gazetteer.json                     # opsional: {"PRODUCT": [...], "EVENT": [...], "LAW": [...]}
```

Mengunduh model NER publik sekali di host (butuh internet), dikunci pada satu revisi:

```bash
REV=a3a3fa494cf7555ef87f446af5e826de3ed181c0   # revisi yang dipakai di VPS sejak 2026-12-07
D=models/cahya-bert-base-indonesian-NER; mkdir -p $D
for f in config.json pytorch_model.bin special_tokens_map.json tokenizer_config.json vocab.txt; do
  curl -sSfL -o $D/$f "https://huggingface.co/cahya/bert-base-indonesian-NER/resolve/$REV/$f"; done
chmod -R a+rX models
```

`nlp-topic-sentiment-v1/` diekstrak dari `nlp-models-v1.zip`; cocokkan SHA-256 dengan `manifest.json` di zip.

Image memasang `torch` (CPU-only) dan `transformers` 5.x dari `requirements-nlp.txt`; build ulang image setelah mengubahnya. Pemakaian RAM saat task berjalan ±1,5 GB (dua model BERT-base).

## Deployment VPS

The operational instance is deployed at `/home/yapuss/cnbc_indonesia_crawler` on the VPS. It uses `docker-compose.vps.yaml` and `db/docker-compose.vps.yaml` overlays: services restart after host reboot, the Airflow worker is limited to two processes, and the web UI binds only to the VPS Tailscale address. PostgreSQL ports bind to VPS loopback only and can be reached from a laptop through SSH port forwarding.

- Airflow UI: `http://100.88.221.38:8080` (connect to the same Tailscale network first).
- Shell access has two independent paths. Tailscale (`ssh yapuss@100.88.221.38`)
  needs that network; where it is blocked or logged out, the Cloudflare tunnel
  works from anywhere: `ssh home-server`, defined in `~/.ssh/config` as
  `ressh.yavuzz.online` with `ProxyCommand cloudflared access ssh`. Document
  both -- a runbook with only the Tailscale path locks out anyone whose network
  blocks it.
- `dags/script/` is owned by uid 50000 (the Airflow user) and `yapuss` has no
  passwordless sudo, so `scp` into it is refused. Write through the container
  that bind-mounts it, which also keeps ownership right:
  `docker exec -i -u 50000 <worker> sh -c "cat > /opt/airflow/dags/script/x.py" < x.py`
- The admin username and generated password are stored in the VPS `.env`; that file is mode `0600`. To retrieve the password on the VPS, run `grep '^_AIRFLOW_WWW_USER_PASSWORD=' /home/yapuss/cnbc_indonesia_crawler/.env`.
- The DAG is unpaused and runs at 00.00, 06.00, 12.00, and 18.00 WIB. The local DAG is paused to prevent duplicate scheduled runs.
- Existing Bronze, Silver, and Gold rows were migrated from the development databases. The latest VPS smoke run completed all four tasks and produced the reports under `output/`.
- Use these commands from the VPS project directory to inspect or operate the deployment:

```bash
docker compose --env-file .env -f db/docker-compose.yaml -f db/docker-compose.vps.yaml ps
docker compose --env-file .env -f docker-compose.yaml -f docker-compose.vps.yaml ps
docker compose --env-file .env -f docker-compose.yaml -f docker-compose.vps.yaml logs --tail 100 airflow-scheduler airflow-worker
```

Keep the local DAG paused while the VPS instance is the scheduled production copy. The application budget is enforced from the Gold `api_usage` ledger; deferred AI work remains available for a later scheduled run.

### Access PostgreSQL from a laptop

Connect the laptop to the same Tailscale network, then run this in PowerShell and leave the window open:

```powershell
ssh -N -L 15432:127.0.0.1:5001 -L 15433:127.0.0.1:5002 -L 15434:127.0.0.1:5003 yapuss@100.88.221.38
```

In DBeaver, create PostgreSQL connections to `127.0.0.1` using local ports `15432` (Bronze), `15433` (Silver), or `15434` (Gold). Database names are `bronze`, `silver`, and `gold`; users and passwords are in the VPS `.env` (`BRONZE_DB_USER` / `BRONZE_DB_PASSWORD`, and corresponding Silver/Gold variables). For the crawl export, use `output/result.json` instead.
