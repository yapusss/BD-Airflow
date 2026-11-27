# Tests

Standard library `unittest` only, so the suite runs inside the Airflow worker
image as-is — no pytest, no extra dependency to keep pinned.

```bash
# locally (needs the project's requirements.txt installed)
python -m unittest discover -s tests -t .

# against the image that actually runs in production
docker compose --env-file .env -f docker-compose.yaml -f docker-compose.vps.yaml \
  exec -T -w /opt/airflow airflow-worker python -m unittest discover -s tests -t .
```

No test touches the network or a database.

| File | Covers |
| --- | --- |
| `test_discovery.py` | listing-walk stop conditions, dedup, host allowlist, URL canonicalisation |
| `test_health.py` | which conditions fail a task and which only warn |
| `test_extraction.py` | article parsing against real saved pages (see `fixtures/README.md`) |
| `test_notify.py` | Telegram delivery, token redaction, and that a broken notifier cannot fail a task |
| `test_analysis_validation.py` | what the paid analysis response must contain, and what is salvaged rather than rejected after billing |
