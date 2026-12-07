# Tests

Standard library `unittest` only, so the suite runs inside the Airflow worker
image as-is — no pytest, no extra dependency to keep pinned.

```bash
# locally (needs the project's requirements.txt installed)
python -m unittest discover -s tests -t .

# against the image that actually runs in production
docker run --rm --entrypoint python \
  -v "$PWD/tests:/opt/airflow/tests:ro" -v "$PWD/dags:/opt/airflow/dags:ro" \
  -w /opt/airflow cnbc-airflow:3.3.2 -m unittest discover -s tests -t .
```

A throwaway container, not `compose exec`: only `dags`, `logs`, `plugins`,
`config` and `output` are bind-mounted into the running services, so anything
copied into a live container's `/opt/airflow/tests` is part of its writable
layer and disappears the next time the container is recreated. Mounting the
host directory read-only keeps the suite reproducible and leaves the running
services untouched.

No test touches the network or a database.

| File | Covers |
| --- | --- |
| `test_discovery.py` | listing-walk stop conditions, dedup, host allowlist, URL canonicalisation |
| `test_health.py` | which conditions fail a task and which only warn |
| `test_extraction.py` | article parsing against real saved pages (see `fixtures/README.md`) |
| `test_notify.py` | Telegram delivery, token redaction, and that a broken notifier cannot fail a task |
| `test_nlp_dataset_export.py` | Silver+Gold join, time-based split and stats for the NLP dataset export |
| `test_local_nlp.py` | local NLP adapter helpers (summary, chunking, entity clean-up, topic floor, needs_review), shadow-mode switches, production/shadow separation in the report |
| `test_ner_labeling.py` | NER teacher labelling: mention cleaning, span offsets, overlap rule, target order |
| `test_analysis_validation.py` | what the paid analysis response must contain, and what is salvaged rather than rejected after billing |
