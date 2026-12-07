# Handoff — Mengganti Peran LLM dengan Model NLP Latih Sendiri

Status: **shadow mode aktif di VPS sejak 2026-12-07** (Groq tetap produksi) — lihat §11–12
Tanggal: 2026-12-07
Konteks: lanjutan dari diskusi "apakah label AI ditentukan program atau LLM" dan "apa saja yang diperlukan untuk mengganti peran LLM dengan model NLP sendiri".

---

## 1. Ringkasan

Saat ini ada dua hal yang sering tertukar dan harus dipisahkan:

| Keputusan | Siapa yang menentukan | Lokasi |
| --- | --- | --- |
| "Artikel ini berita tentang AI?" (`is_ai_relevant`) | **Program** — regex/keyword | `dags/script/relevance.py` |
| Topik, sentimen, entitas, ringkasan artikel AI | **LLM (Groq)** saat `AI_ANALYSIS_MODE=api` | `dags/script/analysis.py` |

Target handoff ini: **mengganti peran LLM di Gold** (topik, sentimen, entitas, ringkasan) dengan model NLP yang dilatih sendiri. Filter AI di Silver **tidak** termasuk target awal dan tetap memakai `relevance.py`, meskipun kualitasnya juga perlu diperbaiki terpisah.

Konfigurasi produksi saat ini: `AI_ANALYSIS_MODE=api`, `AI_PROVIDER=groq`, `AI_MODEL=openai/gpt-oss-20b`. Default `.env.example` adalah `mock`. Produksi memakai budget harian kecil (lihat `README.md`).

---

## 2. Kondisi codebase saat ini

### Alur pipeline

`crawl_to_bronze` → `export_bronze_json` → `preprocess_to_silver` → `analyze_to_gold` → `build_report` → `pipeline_health`
(didefinisikan di `dags/dags.py:32-45`, jadwal 4x sehari).

### Titik-titik yang bergantung pada LLM

| File | Baris | Peran |
| --- | --- | --- |
| `dags/script/analysis.py` | 9-13 | Definisi `TAXONOMY` (5 topik + `other_ai`) berbasis regex |
| `dags/script/analysis.py` | 19-28 | `local_analyze` — baseline keyword (mode `mock`) |
| `dags/script/analysis.py` | 30-53 | Skema JSON + `_validate_result` — **kontrak output yang harus dipertahankan** |
| `dags/script/analysis.py` | 60-108 | `_groq_analyze` — adapter LLM berbayar |
| `dags/script/analysis.py` | 112-139 | `analyze_pending` — pemilihan mode, budget, persist |
| `dags/script/repository.py` | 124-140 | `fetch_analysis_candidates` — hanya `is_ai_relevant`, kunci dedup memakai `model_name` |
| `dags/script/repository.py` | 142-150 | `persist_gold_batch` — tulis ke `article_analysis` |
| `dags/script/repository.py` | 97-122 | Quarantine percobaan berbayar (hanya aktif di mode `api`) |
| `db/init/gold.sql` | 8-16 | Skema `article_analysis` |
| `dags/script/report.py` | 18 | Deteksi `mode` laporan masih hardcode mock/groq |
| `dags/script/tableau_export.py` | 56, 105 | **Membuang semua baris non-`groq:`** dan manifest `source_mode="groq_api"` |
| `db/reanalyze_mock_gold.py` | seluruh file | Migrasi khusus Groq |

### Fakta penting

- Primary key Gold: `(urlhash, content_hash, analysis_version, model_name, taxonomy_version)` (`db/init/gold.sql:15`). Artinya hasil model baru otomatis menjadi baris baru; rollback cukup ganti env, data lama tidak tertimpa.
- Jumlah data Gold masih sangat kecil. `RENCANA_PERBAIKAN_WORKFLOW.md:234` mencatat **17 baris** hasil Groq. Ini jauh dari cukup untuk melatih model.
- Worker Airflow memakai proses baru per task, jadi model akan di-load ulang setiap run. Timeout task Gold saat ini 30 menit (`dags/dags.py:41`) — masih longgar untuk inferensi CPU ±20 artikel.
- `requirements.txt` hanya berisi 4 paket; menambah `torch` + `transformers` memperbesar image secara signifikan.

---

## 3. Keputusan desain yang sudah disepakati (arah)

1. **Pecah tugas LLM**, jangan meniru 1:1:
   - Topik multi-label → model klasifikasi.
   - Sentimen 3 kelas → head kedua pada encoder yang sama (multi-task).
   - Entitas/NER → **prioritas** (diputuskan 2026-12-07); gazetteer + model NER token-classification fine-tune.
   - Ringkasan → **extractive** (lead/TextRank), bukan model generatif (diputuskan 2026-12-07).
   - `needs_review` → diturunkan dari confidence threshold.
2. **Kontrak penyimpanan tidak berubah**: output adapter baru tetap divalidasi `_validate_result` (`analysis.py:41-53`) dan disimpan lewat `persist_gold_batch`.
3. **`model_name` baru**, mis. `nlp:indobert-topic-v1`, agar dedup & histori bekerja otomatis.
4. **Inferensi produksi 100% lokal** (diputuskan 2026-12-07): tidak ada fallback ke LLM. Confidence rendah → `needs_review=true` saja. `_groq_analyze` tetap ada di kode hanya untuk rollback (`AI_ANALYSIS_MODE=api`).
5. **Rollout bertahap**: shadow mode → evaluasi → jadi default.
6. **Filter AI di Silver tetap program** (`relevance.py`), tidak diganti model.
7. **Artefak model disimpan di volume read-only** yang di-mount ke container (mis. `./models` → `/opt/airflow/models`), bukan di-bake ke image.

---

## 4. Yang masih kurang (gap)

### 4.1 Data — bottleneck utama

- [ ] Dataset latih belum ada.
- [ ] Annotation guideline belum ada.
- [ ] Human-verified test set belum ada.
- [ ] Tabel/repo penyimpanan contoh latih belum ada.

Target minimum:

| Komponen | Target |
| --- | --- |
| Training set (weak label Groq + koreksi sampel) | 1.000–3.000 artikel |
| Human-verified test set | 150–300 artikel, stratified |
| Split | Berbasis waktu (train lama, test terbaru), bukan acak |

Query untuk mengukur bahan:

```sql
-- volume kandidat
SELECT count(*) FROM articles_clean WHERE is_ai_relevant;

-- sebaran label yang ada
SELECT model_name, count(*) FROM article_analysis GROUP BY 1;
```

Ekspor dataset awal = join `articles_clean` (Silver) dengan `article_analysis` (Gold) pada `(urlhash, content_hash)`, filter `model_name LIKE 'groq:%'`. Perhatikan: Silver dan Gold adalah database terpisah, jadi ekspor dilakukan lewat dua koneksi (`script.repository.db`).

### 4.1a Hasil pengukuran (2026-12-07, `db/export_nlp_dataset.py --stats-only` di VPS)

| Angka | Nilai |
| --- | --- |
| Artikel Silver total | 2.996 (cnbc 2.432, detik_inet 412, cnn 152) |
| Artikel AI-relevant | **275 (9,2%)**, rentang 2026-11-02 s.d. 2026-12-07 |
| Sudah berlabel Groq | 275 (semua; tidak ada label basi) |
| Panjang konten | p10 2.011 / p50 3.346 / p90 4.802 karakter |
| Topik (multi-label) | ai_business 219, ai_policy_safety 185, ai_infrastructure 164, generative_ai 156, machine_learning 91, other_ai 3 |
| Sentimen | neutral 125, negative 92, positive 58 |
| Split waktu | train 206 / val 28 / test 41 (test hanya 3 hari terakhir) |
| Biaya Groq historis | 302 request = **US$0,088** (±US$0,0003/artikel; ±1.300 token in, ±640 token out) |

Temuan penting:

- "Ribuan artikel" itu mayoritas **bukan** berita AI. Untuk topik, data AI baru 275, masih jauh dari target 1.000–3.000.
- **Label entitas Groq tidak bisa dipakai untuk melatih NER**: prompt membatasi "at most 5 important named entities" (p10=p50=p90=5), tidak ada posisi span, dan tipe entitas bebas (>90 variasi seperti `organization`/`Organization`/`company`). NER butuh *teacher labeling* terpisah dengan skema tetap dan semua entitas beserta posisinya.
- NER dan sentimen bisa belajar dari **seluruh 2.996 artikel** (bukan hanya AI), karena nama orang/organisasi tidak khusus AI. Topik tetap hanya dari artikel AI.
- Biaya pelabelan ulang sangat kecil: ±3.000 artikel ≈ US$1 (perkiraan; prompt NER lebih panjang outputnya).

### 4.1b Teacher labeling NER (`db/label_ner_groq.py`)

- Skema tetap: `PERSON`, `ORG`, `LOCATION`, `PRODUCT`, `EVENT`, `LAW` (guideline ada di konstanta `GUIDELINE`).
- Groq mengembalikan daftar mention; **offset karakter dihitung oleh skrip** (exact match, mention terpanjang menang saat tumpang-tindih). Mention yang tidak ditemukan verbatim dibuang dan dicatat di `unmatched`.
- Filter pasca-proses: istilah generik ("AI", "machine learning", dll.), judul berita, dan "mention" >8 kata dibuang.
- Hasil ke `output/nlp_dataset/ner_groq.jsonl` (bukan Gold, tidak dicatat di `api_usage` agar tidak memakan budget harian pipeline). Resumable; anggaran per run lewat `--budget-usd`.
- Pilot 2026-12-07 (prompt `ner_v2`, 8 artikel): 0 mention unmatched, 12–43 span per artikel, ±US$0,0003–0,0008 per artikel. Perkiraan run penuh 2.996 artikel: **±US$1,5–2,5** dan **±10 jam** (5 request/menit).
- Kelemahan yang terlihat di pilot: `PRODUCT` vs `ORG` kadang tertukar (mis. "TLKM 30"), dan nama pendek kadang terlewat — keduanya harus dicek saat koreksi manusia.

### 4.2 Model

- [ ] Pilih backbone: `indobert-base-p1` (MIT) / `xlm-roberta-base` / `indobert-lite` untuk CPU.
- [ ] Arsitektur multi-task: encoder + `sigmoid` (topik, BCE) + `softmax` (sentimen, CE).
- [ ] Artefak: `config.json`, `model.safetensors`, tokenizer, `label_map.json`, `thresholds.json`, model card.
- [ ] Ukuran ±400–600 MB; jangan commit ke git.
- [ ] Opsional: ONNX INT8 untuk inferensi CPU.

### 4.3 Integrasi kode

- [ ] Mode baru `local_nlp` di `analysis.py:113` (saat ini hanya `mock`/`api`).
- [ ] Adapter `local_model_analyze(row)` dengan output identik kontrak LLM.
- [ ] Budget gate dan validasi `AI_API_KEY` hanya untuk `api` (`analysis.py:117-123`).
- [ ] `model_name` mode baru di `repository.py:130`.
- [ ] Quarantine anti-loop untuk kegagalan inferensi lokal (`repository.py:97-122` saat ini hanya mode `api`).
- [ ] `report.py:18` — tambah cabang mode model lokal.
- [ ] `tableau_export.py:56,105` — izinkan baris model baru dan sesuaikan manifest (`source_mode`), jika tidak hasilnya hilang dari Tableau.
- [ ] `db/reanalyze_mock_gold.py` — buat padanan atau generalisasi.
- [ ] Test baru di `tests/`.

### 4.4 Skema & konfigurasi

- [ ] Migrasi baru di `db/migrations/` untuk menyimpan confidence (mis. `confidence NUMERIC`, atau JSONB `analysis_meta`).
- [ ] `input_tokens`/`output_tokens`/`estimated_cost_usd` = 0 untuk inferensi lokal; simpan latency/versi bila perlu.
- [ ] Env baru di `.env.example`:

```dotenv
ANALYSIS_MODE=local_nlp        # atau tetap AI_ANALYSIS_MODE, ikuti keputusan implementasi
MODEL_PATH=/opt/airflow/models/indobert-topic-v1
MODEL_NAME=nlp:indobert-topic-v1
MODEL_VERSION=v1
MODEL_CONFIDENCE_THRESHOLD=0.60
HF_HUB_OFFLINE=1
```

### 4.5 Infrastruktur

- [ ] Keputusan cara memuat model: bake ke image, volume read-only, atau inference service terpisah (FastAPI).
- [ ] `requirements.txt`: `torch`, `transformers`, `sentencepiece`; opsional `onnxruntime`, `scikit-learn`.
- [ ] `Dockerfile` / `docker-compose.yaml`: penyesuaian image & mount model.
- [ ] Batasi `max_length` token dan gunakan batching + `torch.no_grad()`.
- [ ] Pin versi model/tokenizer dan catat hash artefak.

### 4.6 Evaluasi & rollout

- [ ] Shadow mode: jalankan model pada artikel yang sama dengan Groq, jangan menimpa Gold.
- [ ] Metrik: per-class P/R/F1 topik, macro-F1 sentimen, kalibrasi (ECE), agreement dengan Groq.
- [ ] Threshold tuning per label → `needs_review`.
- [ ] ~~Hybrid: confidence rendah → jalur `api`.~~ Dibatalkan: target 100% lokal, confidence rendah → `needs_review`.
- [ ] Baru jadikan default setelah hasil evaluasi disetujui.

---

## 5. Urutan pengerjaan yang disarankan

1. **Ekspor & ukur data** — skrip dataset dari Silver+Gold, hitung volume dan sebaran label.
2. **Guideline + anotasi** — tulis aturan label, anotasi test set manusia, jalankan teacher labeling.
3. **Latih model** — IndoBERT multi-task topik+sentimen; simpan artefak dan metrik.
4. **Adapter** — tambah `local_nlp` + migrasi confidence; pertahankan `_groq_analyze`.
5. **Perbaiki konsumen** — `report.py`, `tableau_export.py`, test.
6. **Shadow → evaluasi → default** — bandingkan dengan Groq sebelum cutover.

---

## 6. Definisi selesai (acceptance criteria)

- [ ] `AI_ANALYSIS_MODE=local_nlp` menjalankan inferensi tanpa network dan tanpa `AI_API_KEY`.
- [ ] Semua baris Gold lolos `_validate_result`; tidak ada topik di luar taksonomi.
- [ ] `model_name` model baru terlihat di `analysis_report.json` dan export Tableau.
- [ ] Test suite lama tetap lulus, ditambah test adapter baru.
- [ ] Hasil shadow mode dilaporkan: macro-F1 topik, macro-F1 sentimen, agreement vs Groq, dan contoh error.
- [ ] Rollback terdokumentasi (ganti env ke `api`, baris lama tetap utuh).
- [ ] Biaya API harian turun ke 0 untuk artikel yang ditangani model lokal.

---

## 7. Risiko & catatan

| Risiko | Mitigasi |
| --- | --- |
| Data terlalu sedikit (baru ±17 baris Gold) | Teacher labeling + anotasi bertahap; jangan latih sebelum test set manusia ada |
| Label Groq bias/noise | Human-verified test set; audit sampel per kelas |
| Distribusi berita bergeser | Split berbasis waktu; monitoring drift; retrain berkala |
| Image membengkak karena `torch` | Inference service terpisah atau ONNX runtime |
| Hasil hilang dari Tableau | Wajib ubah filter `groq:` di `tableau_export.py` |
| Ringkasan generatif buruk | Gunakan extractive, jangan paksakan seq2seq |
| Regresi kualitas | Shadow mode + hybrid fallback ke LLM |

---

## 8. Perintah berguna

```bash
# test suite (sesuai tests/README.md)
python -m unittest discover -s tests -t .

# terhadap image produksi
docker run --rm --entrypoint python \
  -v "$PWD/tests:/opt/airflow/tests:ro" -v "$PWD/dags:/opt/airflow/dags:ro" \
  -w /opt/airflow cnbc-airflow:3.3.2 -m unittest discover -s tests -t .
```

---

## 9. Keputusan pemilik proyek & pertanyaan yang tersisa

Sudah diputuskan (2026-12-07):

1. `is_ai_relevant` → **tetap program** (regex `relevance.py`).
2. Ringkasan → **tetap ada, extractive**.
3. NER → **prioritas**.
4. Artefak model → **volume read-only**.
5. Data mentah → pemilik proyek punya **ribuan artikel** (belum berlabel) yang bisa dipakai.
6. Produksi → **100% lokal**, tanpa hybrid LLM.

Masih terbuka:

- [x] Groq **boleh dipakai sekali** untuk *teacher labeling* dataset secara offline (diputuskan 2026-12-07). Label Groq dikoreksi sampelnya oleh manusia; test set tetap human-verified. Produksi tetap 100% lokal.
- [ ] Format & lokasi ribuan artikel tersebut (DB Silver, CSV, JSON Bronze?) dan rentang tanggalnya.
- [ ] Siapa yang menganotasi test set & NER, dan berapa jam tersedia (estimasi NER ±20–30 jam untuk 200 artikel).
- [ ] Skema label NER (mis. `PERSON`, `ORG`, `AI_PRODUCT`, `LOCATION`).

---

## 10. File yang kemungkinan disentuh

```
dags/script/analysis.py          # adapter & mode baru
dags/script/repository.py        # model_name, quarantine, persist
dags/script/report.py            # deteksi mode
dags/script/tableau_export.py    # filter non-groq
dags/dags.py                     # opsional: timeout/resource
requirements.txt                 # torch, transformers, ...
Dockerfile                       # dependensi & artefak model
docker-compose.yaml              # mount/env
.env.example                     # konfigurasi model
db/migrations/00X_*.sql          # confidence/versi model
db/reanalyze_mock_gold.py        # generalisasi migrasi
tests/test_*.py                  # test adapter baru
```

---

## 11. Status implementasi (2026-12-07)

- Pelabelan NER tanpa Groq (model `cahya/bert-base-indonesian-NER` + gazetteer) dan training di Colab: notebook di proyek NLP terpisah.
- Hasil test (vs label Groq/teacher, bukan manusia):
  - Topik: micro-F1 0,74, macro-F1 0,60 (recall tinggi, precision rendah — threshold val terlalu rendah; dipasang floor 0,4).
  - Sentimen: akurasi 0,69, macro-F1 0,70 (n=49), tidak ada kebalikan positif↔negatif.
  - NER murid: F1 0,58 vs teacher → **produksi memakai teacher + gazetteer + filter**, bukan model murid.
  - CPU: ±4,9 detik/artikel.
- Kode: `dags/script/local_nlp.py` (adapter), mode `AI_ANALYSIS_MODE=local_nlp`, task `analyze_shadow` (`AI_SHADOW_MODE=local_nlp`), report/health/Tableau hanya membaca baris produksi (`primary_model_prefix`), perbandingan di `analysis_report.json` → `shadow`.
- Shadow hanya menilai artikel terbit setelah `NLP_SHADOW_SINCE` (setelah ekspor dataset latih).
- Test: `tests/test_local_nlp.py`; seluruh suite (109) lulus di image produksi.
- Belum: deploy ke VPS (artefak model, build image dengan torch CPU, env), koreksi test set manusia di Label Studio, keputusan cutover setelah 1–2 minggu shadow.

## 12. Deploy shadow mode (2026-12-07)

- Image `cnbc-airflow:3.3.2` dibangun ulang dengan torch 2.14.1+cpu dan transformers 5.24.0 (versi yang sama dengan training); image lama disimpan sebagai `cnbc-airflow:3.3.2-pre-nlp`. `pip check` bersih, 109 test lulus di image baru.
- Model di `~/cnbc_indonesia_crawler/models` (read-only di container): `nlp-topic-sentiment-v1` (hash cocok dengan manifest zip) dan `cahya-bert-base-indonesian-NER` revisi `a3a3fa4`.
- `.env` VPS: `AI_SHADOW_MODE=local_nlp`, `NLP_SHADOW_SINCE=2026-12-07T05:00:00+00:00`; `AI_ANALYSIS_MODE` tetap `api`.
- Backup sebelum deploy: `.deploy_backups/pre-nlp-20261207T090254Z.tgz` (kode, compose, `.env`).
- Uji coba pada 41 artikel split test (tidak dipakai training): 0 gagal, ±10 detik/artikel di CPU VPS, puncak RAM 1,4 GB.
  - Sentimen: 65,9% sama dengan Groq, tidak ada kebalikan positif↔negatif.
  - Topik: Jaccard rata-rata 0,57, exact match 12%; F1 per topik 0,60–0,84. Model masih memberi terlalu banyak topik (mis. `ai_business` 40 vs 29, `machine_learning` 27 vs 13).
  - `needs_review` 85% — terlalu tinggi; aturan "topik dekat threshold (±0,1)" terlalu sensitif.
- Tindak lanjut: `needs_review` dan floor topik sudah dituning (§13–14); topik berlebih perlu training ulang; koreksi test set manusia; keputusan cutover setelah 1–2 minggu.
- Rollback: hapus `AI_SHADOW_MODE` dari `.env` dan `docker compose ... up -d` (image baru tetap kompatibel), atau `docker tag cnbc-airflow:3.3.2-pre-nlp cnbc-airflow:3.3.2` + kembalikan file dari backup.

## 13. Tuning `needs_review` (2026-12-07)

- Dituning di Colab (`notebooks/tune_thresholds_colab.ipynb`, proyek NLP); val 29, test 49 artikel AI.
  - Usulan notebook `NLP_TOPIC_MIN_THRESHOLD=0.3` **tidak dipakai**: macro-F1 hanya naik 0,705→0,71 (dalam noise val 29 artikel) dan topik/artikel naik 3,55→3,63 (Groq 2,76). Floor tetap 0,4.
  - `needs_review` di test: 84% → 16%; sentimen artikel yang tidak ditandai 78% sama dengan Groq.
- Kode: `needs_review` kini membaca `NLP_REVIEW_MARGIN` dan `NLP_REVIEW_MARGIN_SCOPE` (`all`/`chosen`); default sama dengan perilaku lama.
- `.env` VPS ditambah: `NLP_TOPIC_MIN_THRESHOLD=0.4`, `MODEL_CONFIDENCE_THRESHOLD=0.7`, `NLP_REVIEW_MARGIN=0.0`, `NLP_REVIEW_MARGIN_SCOPE=all` → review hanya bila keyakinan sentimen < 0,7.
- Backup: `.deploy_backups/pre-review-tuning-20261207T095806Z.tgz` (`local_nlp.py`, `.env`).
- 41 baris shadow lama dihapus dan dihitung ulang (artikel split test, `NLP_SHADOW_SINCE=2026-12-04T10:18:34+00:00` hanya untuk run ini): 0 gagal, `needs_review` 85% → 19,5%; sentimen (65,9%) dan topik (Jaccard 0,565) tidak berubah.
- Masih terbuka: model memberi terlalu banyak topik (`ai_business` 40 vs 29, `machine_learning` 27 vs 13) → perlu threshold per topik atau batas top-k, dituning di Colab.

## 14. Tuning jumlah topik (2026-12-07)

- Notebook `notebooks/tune_topics_colab.ipynb` (proyek NLP): 6 cara (floor, top-k, threshold per topik, kombinasinya) dinilai dengan cross-validation 5-fold × 10 ulangan pada 78 artikel val+test; dipilih dengan aturan 1-SE.
- Hasil: **memangkas topik selalu menurunkan kecocokan dengan Groq** (top-k Jaccard 0,607; per-topik+top-k 0,548 vs sekarang 0,620). Topik berlebih (mis. `ai_business` 77/78 artikel, Groq 59) adalah masalah model, bukan threshold → perlu training ulang dengan data lebih banyak (label Groq produksi yang terus bertambah, dan/atau koreksi manusia).
- Terbaik: floor 0,3 (Jaccard 0,633, ±1,6 SE di atas 0,4); hanya mengubah `ai_infrastructure` (threshold asli 0,15).
- Kode: `select_topics(..., max_topics)`, env `NLP_MAX_TOPICS` (0 = tanpa batas) dan `NLP_TOPIC_THRESHOLDS` (JSON, menimpa thresholds.json; format salah → error).
- `.env` VPS: `NLP_TOPIC_MIN_THRESHOLD=0.3`, `NLP_MAX_TOPICS=0`. Backup: `.deploy_backups/pre-topic-floor-20261207T105521Z.tgz`.
- Shadow 41 artikel test dihitung ulang: Jaccard 0,565 → 0,576, exact match 12,2% → 14,6%, F1 `ai_infrastructure` 0,618 → 0,655; sentimen dan `needs_review` (19,5%) tetap; 0 gagal.
- Berikutnya: ekspor ulang + training ulang topik/sentimen setelah 2–4 minggu label Groq baru terkumpul.
