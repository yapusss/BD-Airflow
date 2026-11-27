# Rencana implementasi visualisasi Tableau — CNBC Indonesia AI

## 1. Tujuan dan batas pekerjaan

Membuat workbook Tableau Desktop 2026.3 yang menjawab: topik AI apa yang muncul dalam artikel CNBC Indonesia, bagaimana sebaran waktu dan sentimennya, entitas apa yang disebut, dan artikel mana yang mendasari setiap angka. Workbook dibuat **manual di Tableau Desktop** dari berkas CSV hasil ekspor pipeline; Tableau MCP/Studio tidak menjadi prasyarat. Biaya API ditampilkan pada tab operasional terpisah agar tidak tertukar dengan jumlah artikel.

Implementasi workbook dan snapshot awal tersedia di [`tableau/README.md`](tableau/README.md). Bagian berikut tetap menjadi spesifikasi teknis dan daftar kriteria untuk pengembangan berikutnya. Implementasi hanya menyentuh proyek `cnbc_indonesia_crawler`, bukan `aiflow_template`.

Kondisi acuan pada laporan lokal terakhir, 18 November 2026: 17 analisis Gold, semuanya `groq:openai/gpt-oss-20b`; tanggal publikasi 2–18 November; sentimen 8 negatif, 6 netral, 3 positif. Angka ini adalah **snapshot**, bukan nilai tetap di workbook. Periksa database lagi saat ekspor karena DAG terus berjalan.

## 2. Arsitektur data dan keputusan teknis

```text
PostgreSQL Silver: articles_clean ──┐
                                   ├─ skrip ekspor read-only ── articles.csv
PostgreSQL Gold: article_analysis ──┤                         ├─ article_topics.csv
                                   │                         ├─ article_entities.csv
PostgreSQL Gold: api_usage ─────────┘                         ├─ api_usage_daily.csv
                                                             └─ manifest.json
                                                                   ↓
                                                        Tableau Desktop 2026.3
                                                                   ↓
                                                        workbook .twbx
```

Silver dan Gold berada di **database PostgreSQL terpisah**. Karena itu, exporter Python membaca keduanya melalui konfigurasi koneksi proyek lalu menggabungkan record berdasarkan `urlhash` dan `content_hash` di memori. Tableau membaca CSV lokal yang stabil, sehingga tidak membutuhkan koneksi SSH aktif saat membuka workbook. Jangan menyimpan kata sandi database atau API di CSV, manifest, ataupun `.twbx`.

Data untuk visualisasi editorial hanya berasal dari `article_analysis` Gold yang `model_name LIKE 'groq:%'`, memiliki pasangan Silver dengan `is_ai_relevant=true`, dan URL berhostname tepat `cnbcindonesia.com` atau `www.cnbcindonesia.com`. Gunakan isi Gold untuk `topics`, `sentiment`, `entities`, `summary`, `needs_review`, `model_name`, dan metadata token; gunakan Silver untuk `title`, `url`, `published_at`, `tag`, dan `author`. Jika `content_hash` Gold tidak sama dengan Silver saat ini, jangan gabungkan versi berbeda: catat dalam manifest sebagai `unmatched_version` untuk diperiksa.

Jika satu artikel memiliki beberapa analisis Groq akibat perubahan versi/model, pilih **satu hasil terbaru per `urlhash`** secara deterministik: `analyzed_at DESC`, lalu `analysis_version`, `taxonomy_version`, `model_name`, dan `content_hash` sebagai pemutus seri. Simpan metadata hasil terpilih di `articles.csv`. Record yang tidak terpilih tetap ada di database, tetapi tidak menggandakan artikel dalam dashboard.

## 3. Kontrak dataset ekspor

Implementasikan `dags/script/tableau_export.py` sebagai skrip read-only. Lokasi ini ter-mount di worker dan dapat memakai `script.repository.db`; berkas ekspor sementara ditulis ke direktori sementara lalu dipindahkan secara atomik ke `output/tableau/` setelah semua validasi lulus. Unduh direktori tersebut ke laptop. CSV memakai UTF-8 dengan BOM agar teks Indonesia terbaca baik oleh Tableau/Excel, header stabil, pemisah koma, dan tanggal ISO 8601. `manifest.json` memakai UTF-8 biasa.

| Berkas | Satu baris mewakili | Kolom wajib |
|---|---|---|
| `articles.csv` | Satu artikel dengan satu analisis Groq terpilih | `article_id`, `url`, `title`, `published_at_wib`, `published_date_wib`, `analyzed_at_utc`, `sentiment`, `summary`, `needs_review`, `model_name`, `analysis_version`, `taxonomy_version`, `topics_display`, `entities_display`, `entity_count`, `topic_count`, `input_tokens`, `output_tokens`, `estimated_cost_usd` |
| `article_topics.csv` | Satu pasangan artikel–topik yang unik | `article_id`, `topic_code`, `topic_label` |
| `article_entities.csv` | Satu pasangan artikel–entitas yang unik | `article_id`, `entity_name`, `entity_type` |
| `api_usage_daily.csv` | Satu tanggal pemakaian API dalam WIB | `usage_date_wib`, `provider`, `model_name`, `request_count`, `input_tokens`, `output_tokens`, `estimated_cost_usd` |
| `manifest.json` | Satu batch ekspor | `generated_at_utc`, `source_mode`, `article_count`, `topic_link_count`, `entity_link_count`, `zero_entity_article_count`, `unmatched_version_count`, `excluded_non_groq_count`, `date_min_wib`, `date_max_wib`, `schema_version` |

`article_id` adalah `urlhash` yang di-trim menjadi 32 karakter. Dalam cakupan ini satu URL adalah satu artikel. Dedupikasi topik berdasarkan `(article_id, topic_code)`; jumlah seluruh topik boleh lebih besar dari jumlah artikel. Dedupikasi entitas berdasarkan `(article_id, lower(trim(entity_name)), lower(trim(entity_type)))` sambil mempertahankan ejaan nama untuk tampilan. `entities=[]` menghasilkan **nol baris** di `article_entities.csv` dan `entity_count=0` di `articles.csv`; jangan membuat entitas bernama `Unknown` atau menganggap ekstraksinya gagal.

Konversi `published_at` yang bertipe `TIMESTAMPTZ` ke `Asia/Jakarta` sebelum membuat tanggal publikasi. Nilai tanggal kosong tetap kosong dan masuk hitungan kualitas data, bukan dipaksa menjadi tanggal ekspor. `api_usage_daily.csv` dibuat langsung dari ledger `api_usage`, **tanpa join ke artikel**: ledger menyimpan panggilan ulang dan histori biaya, termasuk record yang artikelnya pernah dibersihkan. Jangan gunakan jumlah request sebagai jumlah artikel unik.

## 4. Model data di Tableau

1. Hubungkan `articles.csv` sebagai tabel utama.
2. Tambahkan `article_topics.csv` dan `article_entities.csv` sebagai **logical relationships**, masing-masing lewat `article_id`. Gunakan hubungan satu artikel ke banyak baris topik/entitas. Hindari physical join ketiga CSV karena kombinasi topik × entitas akan menggandakan hitungan dan biaya.
3. Tambahkan `api_usage_daily.csv` sebagai **data source terpisah** untuk tab operasional; tidak perlu hubungan dengan `articles.csv`.
4. Periksa tipe: `published_date_wib` dan `usage_date_wib` = Date; `published_at_wib`/`analyzed_at_utc` = Date & Time; `needs_review` = Boolean; token = Whole Number; biaya = Decimal; `article_id` = String.
5. Gunakan `COUNTD([article_id])` untuk semua ukuran jumlah artikel. Untuk topik dan entitas, tampilkan jumlah artikel unik per kategori. `SUM([estimated_cost_usd])` dari tabel artikel hanya menggambarkan biaya **hasil terpilih**; grafik biaya operasional selalu mengambil `api_usage_daily.csv`.
6. Jika Tableau 2026.3 tidak menerapkan filter topik/entitas lintas relationship seperti yang diharapkan, buat worksheet detail yang memakai relationship sama dan validasi filter action pada 2–3 artikel sebelum menyusun dashboard penuh. Jangan mengganti model dengan physical join yang menghasilkan duplikasi.

## 5. Sheet dan dashboard yang dibuat manual

### Dashboard A — Ringkasan pemberitaan AI

Ukuran desktop awal sekitar 1366 × 768 px; layout memakai container agar dapat diubah ukurannya. Judul: **Berita AI CNBC Indonesia**. Subjudul dinamis: rentang tanggal publikasi, jumlah artikel unik, model analisis, dan waktu ekspor dari manifest. Label tetap: **“Temuan pada sampel artikel yang tersedia; bukan ukuran seluruh pemberitaan AI.”**

| Sheet | Jenis dan pengaturan | Makna |
|---|---|---|
| KPI Artikel | Teks besar `COUNTD(article_id)` | Besar sampel setelah filter |
| KPI Ditinjau | Teks `COUNTD(article_id)` dengan `needs_review=true` | Banyak hasil yang meminta pemeriksaan manusia |
| KPI Tanpa Entitas | Teks `COUNTD(article_id)` dengan `entity_count=0` | Cakupan ekstraksi entitas |
| Topik AI | Batang horizontal, `topic_label` di Rows, `COUNTD(article_id)` di Columns, urut menurun, label angka | Frekuensi artikel per topik; kategori boleh tumpang tindih |
| Publikasi per waktu | Batang per tanggal WIB; saat rentang bertambah, ganti ke minggu/bulan dengan parameter granularitas | Volume artikel dalam dataset per periode; tanggal kosong dilaporkan terpisah |
| Sentimen | Batang horizontal atau bertumpuk, tiga kategori dengan jumlah dan persentase dari artikel terfilter | Komposisi klasifikasi model; bukan opini semua pembaca/penerbit |
| Entitas teratas | Batang horizontal Top 10 `entity_name`, hitung artikel unik; tooltip menyebut `entity_type` | Nama yang sering muncul; jangan gabungkan nama berbeda tanpa aturan eksplisit |

Warna sentimen konsisten di seluruh workbook: negatif merah lembut, netral abu, positif hijau; topik dan entitas memakai satu warna aksen berbeda. Semua chart memiliki tooltip berisi hitungan artikel unik dan konteks kategori. Hindari pie chart dan word cloud karena kategori topik bertumpang tindih serta jumlah sampel masih kecil.

Filter global: rentang `published_date_wib`, `topic_label`, `sentiment`, dan `needs_review`. Tambahkan aksi klik batang topik/sentimen/entitas untuk menyaring tabel detail. Beri tombol atau instruksi **hapus seleksi** agar pengguna mudah kembali ke seluruh sampel.

### Dashboard B — Telusur artikel

Tabel dengan `published_date_wib`, `title`, `sentiment`, gabungan topik, gabungan entitas, `needs_review`, `summary`, serta URL. Satu baris harus tetap satu `article_id`; jika field dari tabel relasi membuat baris berulang, sediakan kolom daftar topik/entitas yang dirangkum dalam `articles.csv` khusus tampilan detail. Judul dapat membuka URL CNBC melalui **URL Action**; gunakan URL dari Silver yang sudah lolos validasi domain. Tambahkan filter kata dalam judul dan tanggal.

Tampilkan teks bantuan: `needs_review=true` berarti model menyarankan pemeriksaan manual, bukan vonis bahwa artikel salah. Tampilkan `—` untuk entitas kosong, dengan tooltip “Tidak ada entitas yang dikembalikan model”. Jangan tampilkan isi artikel penuh di tabel agar tetap terbaca.

### Dashboard C — Pemakaian AI API (operasional)

Data source: `api_usage_daily.csv`. Kartu total request, input token, output token, dan estimasi biaya dalam USD. Diagram batang biaya per hari WIB dengan garis referensi `AI_DAILY_BUDGET_USD` bila nilainya disalin ke parameter Tableau. Tooltip menyatakan biaya berasal dari **request**, termasuk percobaan ulang yang mendapat respons dan tercatat di ledger. Sediakan catatan bahwa biaya ini adalah estimasi aplikasi dan total historis dapat memuat artikel yang sudah dihapus dari Gold.

Tab ini tidak dipakai untuk menyimpulkan topik atau sentimen. Jangan menampilkan API key, header request, atau kredensial PostgreSQL.

## 6. Urutan implementasi

1. **Audit sumber:** baca jumlah Silver relevan, Gold per `model_name`, kesesuaian hash Gold–Silver, tanggal kosong, jumlah entitas kosong, dan pemakaian API harian. Catat angka pada manifest; jika analisis mock muncul lagi, selidiki mode worker sebelum ekspor.
2. **Buat exporter:** tulis `dags/script/tableau_export.py` dengan kontrak pada bagian 3. Gunakan koneksi database dari environment worker, bukan nilai kredensial di kode. Tidak ada panggilan Groq dari exporter. Jalankan di VPS dari direktori proyek dengan perintah berikut:

   ```bash
   docker compose --env-file .env -f docker-compose.yaml -f docker-compose.vps.yaml exec -T airflow-worker python /opt/airflow/dags/script/tableau_export.py --output /opt/airflow/output/tableau
   ```

   Direktori host yang dihasilkan adalah `/home/yapuss/cnbc_indonesia_crawler/output/tableau/`.
3. **Validasi berkas:** pastikan `articles.csv` satu baris per `article_id`, seluruh URL domain CNBC, seluruh model berawalan `groq:`, key topik/entitas ada di artikel utama, dan semua jumlah artikel pada rollup memakai `COUNTD`. Bandingkan hasil agregasi CSV dengan query Gold pada snapshot ekspor yang sama.
4. **Salin data ke laptop:** unduh direktori ekspor VPS dengan SFTP/SCP melalui Tailscale dan letakkan CSV serta manifest di `cnbc_indonesia_crawler/output/tableau/`. Catat timestamp ekspor. Folder `output/` memang diabaikan Git agar data mentah dan snapshot tidak masuk repo tanpa sengaja.
5. **Bangun data source Tableau:** buka Tableau 2026.3, pilih Text File untuk `articles.csv`, tambah dua relationship, lalu data source terpisah untuk biaya. Periksa data types dan sampel baris sebelum membuat sheet.
6. **Bangun sheet satu per satu:** buat KPI, topik, waktu, sentimen, entitas, dan detail. Setelah tiap sheet, bandingkan angka dengan CSV. Simpan workbook sementara secara berkala.
7. **Susun dashboard A/B/C:** gunakan container, filter, tooltip, aksi klik, dan URL Action. Periksa bahwa seleksi topik tidak mengubah penyebut persentase secara keliru serta entitas kosong tetap terhitung dalam KPI cakupan.
8. **Periksa tampilan:** buka pada resolusi laptop dan layar presentasi. Pastikan judul, legenda, label, tabel, serta tooltip dapat dibaca; angka tidak terpotong. Periksa filter reset, klik URL, dan kondisi filter menghasilkan nol artikel.
9. **Simpan dan serahkan:** simpan workbook paket sebagai `tableau/CNBC_AI_News_Dashboard.twbx` agar snapshot data ikut terbawa. Sertakan manifest dan catatan ekspor terbaru. Saat data bertambah, jalankan exporter ulang dan refresh data source Tableau sebelum menyimpan versi workbook berikutnya.

## 7. Kriteria selesai dan keterbatasan interpretasi

- Workbook dapat dibuka di Tableau Desktop 2026.3 tanpa Tableau MCP, tanpa koneksi VPS aktif, dan tanpa prompt kredensial database.
- Semua hasil editorial di workbook berasal dari Groq dan URL CNBC; jumlah artikel unik di KPI sama dengan `article_count` manifest. Pada snapshot 18 November ini acuan awalnya **17**.
- Pada snapshot acuan, sentimen berjumlah 8 negatif + 6 netral + 3 positif = 17; frekuensi topik adalah 12, 11, 10, 10, dan 9. Jumlah topik melebihi 17 karena satu artikel dapat memiliki beberapa topik.
- Tabel detail menampilkan satu baris per artikel, URL Action membuka artikel yang benar, dan artikel berentitas kosong tetap terlihat.
- Biaya API harian berasal dari ledger tanpa penggandaan karena hubungan topik/entitas. Selisih jumlah request dan artikel dijelaskan di dashboard.
- Laporan menampilkan tanggal dan jumlah sampel. Perubahan beberapa hari pada 17 artikel **belum cukup** untuk klaim tren umum; interpretasi dibatasi pada sampel yang berhasil dicrawl, lolos filter lokal, dan dianalisis Groq.

## 8. Risiko yang ditangani dalam desain

| Risiko | Pencegahan |
|---|---|
| Topik atau entitas membuat jumlah artikel membengkak | Logical relationships dan `COUNTD(article_id)`; tidak memakai physical join banyak-ke-banyak |
| Hasil lama/mock masuk dashboard | Filter eksplisit `model_name LIKE 'groq:%'`, audit model di manifest |
| Artikel berubah setelah analisis | Pasangkan `urlhash` **dan** `content_hash`; laporkan versi yang tidak cocok |
| URL penerbit lain berlabel CNBC | Validasi hostname URL; label `source` saja tidak dipakai |
| Biaya terlihat lebih rendah/tinggi karena join | Ledger API diekspor dan divisualisasikan terpisah |
| Dataset terlalu kecil untuk klaim tren | Gunakan batang per periode, tampilkan ukuran sampel, batasi interpretasi |
| Tableau 2026.3 tidak memiliki fitur MCP Studio | Pembuatan workbook dan dashboard lewat antarmuka Tableau Desktop biasa |

