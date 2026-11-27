# Rencana perbaikan workflow CNBC Indonesia

## Tujuan dan batas proyek

Dokumen ini berlaku untuk `cnbc_indonesia_crawler`. Folder `aiflow_template` adalah proyek contoh yang terpisah. Target workflow: crawl berita CNBC Indonesia, simpan hasil ekstraksi mentah ke Bronze, bersihkan dan tandai relevansi AI di Silver, lalu analisis artikel AI dan sajikan hasilnya di Gold. Pemanggilan AI API menunggu pemilihan provider dan model; workflow dasar harus bisa berjalan tanpa biaya API.

## Kondisi saat ini

| Komponen | Kondisi | Dampak |
| --- | --- | --- |
| `dags/dags.py` | Hanya memanggil `script.main.main` | DAG berhenti setelah menghasilkan JSON. |
| `dags/script/main.py` | Membersihkan isi dan memfilter AI saat crawl, kemudian menulis `result.json` | Data yang tidak lolos filter hilang; Bronze tidak menerima data mentah. |
| Deduplikasi | Membandingkan URL hash dengan `result.json` | Tidak mengetahui data yang sudah ada di Bronze jika JSON berbeda/hilang. |
| `dags/script/ingestion.py` | Memiliki fungsi insert Bronze, tetapi tidak dipanggil; koneksi dan sandi ditulis langsung | Ingestion database belum menjadi bagian workflow. |
| `dags/script/preprocessing.py` | Tidak dipanggil DAG; fungsi pembersihan belum siap dipakai sebagai transformasi Silver | Belum ada tahap Bronze → Silver. |
| `db/create_table_articles.sql` | Membuat tabel Bronze dengan `DROP TABLE IF EXISTS`; `urlhash` belum unik | Berisiko menghapus data dan membiarkan duplikasi. |
| `db/docker-compose.yaml` | Menyediakan tiga PostgreSQL, tetapi belum membentuk replikasi WAL | Bronze/Silver/Gold adalah database terpisah, bukan primary/standby. |
| AI API dan visualisasi | Belum ada pada proyek ini | Belum tersedia keluaran analisis penelitian. |

## Alur target

`Daftar URL → cek hash di Bronze → ambil detail → simpan ekstraksi mentah ke Bronze → preprocessing dan relevansi AI → Silver → analisis artikel relevan → Gold → grafik/ringkasan`

`result.json` boleh menjadi ekspor atau arsip pemeriksaan, tetapi identitas artikel yang sudah diproses harus mengacu pada database. Perubahan konten dan aturan analisis harus dapat diproses ulang melalui versi transformasi, tanpa menghapus Bronze.

## Urutan implementasi

### 1. Rapikan skema dan koneksi database

- Buat migrasi atau skrip inisialisasi yang aman dijalankan berulang kali; jangan gunakan `DROP TABLE` pada alur startup.
- Bronze: `articles_raw` dengan `urlhash` primary key, URL, judul, tanggal mentah, isi mentah, tag, penulis, `raw_payload` JSON, waktu crawl, dan sumber.
- Silver: `articles_clean` dengan `urlhash` primary key, tanggal terstandardisasi, isi bersih, `is_ai_relevant`, alasan/sinyal relevansi, versi preprocessing, dan waktu proses.
- Gold: tabel analisis dengan `urlhash`, taxonomy, topik, sentimen, entitas, ringkasan, model/versi prompt, serta metrik penggunaan API bila kelak diaktifkan.
- Ambil host, port, user, dan sandi dari environment; di jaringan Docker gunakan nama service database, bukan `localhost`.
- **Selesai jika:** skema dapat dibuat ulang tanpa menghapus data dan koneksi dari worker Airflow berhasil.

### 2. Pisahkan crawler dari preprocessing

- `main.py` hanya menemukan URL, mengekstrak field artikel, dan mengirim record mentah ke Bronze. Pembersihan minimal untuk membaca teks HTML boleh dilakukan, tetapi simpan juga representasi mentah agar dapat ditelusuri.
- Hapus filter relevansi AI dari keputusan menyimpan ke Bronze; simpan artikel yang berhasil diekstrak meski belum jelas relevansinya.
- Baca hash yang sudah ada di Bronze sebelum membuka detail artikel. Pertahankan constraint unik dan `INSERT ... ON CONFLICT DO NOTHING` sebagai pengaman saat dua run berdekatan.
- Jadikan `result.json` ekspor data, bukan sumber utama deduplikasi; ekspor dilakukan setelah penyimpanan berhasil.
- **Selesai jika:** run kedua tidak mengambil ulang detail URL yang telah ada dan jumlah baris Bronze tetap sama.

### 3. Bangun transformasi Bronze → Silver

- Ambil hanya artikel baru atau artikel yang versi preprocessing-nya berubah.
- Normalisasi Unicode, spasi, tanggal, judul, tag, penulis, dan isi; hapus boilerplate dengan aturan yang dapat ditinjau. Jangan ubah record Bronze.
- Validasi URL, judul, isi, dan tanggal; catat record gagal beserta alasan tanpa menggagalkan seluruh batch.
- Terapkan filter relevansi AI pada teks bersih; simpan hasil sebagai flag dan alasan, bukan menghapus artikel yang tidak relevan.
- Upsert Silver berdasarkan `urlhash` dan versi preprocessing.
- **Selesai jika:** Bronze tetap mentah, Silver berisi data bersih, dan run ulang tidak menggandakan baris.

### 4. Sambungkan DAG dan operasional batch

- Buat task berurutan: `crawl_to_bronze → preprocess_to_silver → analyze_to_gold → build_report`.
- Untuk pengujian awal, jalankan manual dan batasi jumlah halaman/artikel melalui environment. Setelah stabil, atur jadwal sesuai kebutuhan crawl.
- Catat metrik tiap tahap: URL ditemukan, dilewati, berhasil, gagal, masuk Bronze, diproses Silver, relevan AI, pending Gold.
- Atur retry terbatas untuk kegagalan jaringan, timeout, dan koneksi database; pastikan setiap task aman dijalankan ulang.
- Pastikan dependensi Python terpasang pada image Airflow dan path output dapat ditulis worker.
- **Selesai jika:** satu run DAG manual menyelesaikan seluruh task dan run kedua tidak menciptakan duplikasi.

### 5. Analisis Gold bertahap

- Tahap awal tanpa API: hitung jumlah artikel, frekuensi topik berbasis taxonomy tetap, entitas sederhana, dan tren berdasarkan tanggal; ekspor tabel/grafik yang jelas menyatakan ukuran sampel.
- Saat provider/model dipilih: gunakan artikel Silver yang relevan saja; cek cache berdasarkan hash konten serta versi model, prompt, dan taxonomy sebelum request.
- Batasi artikel per batch, token input/output, request per menit, dan anggaran harian/bulanan. Simpan pemakaian dan biaya estimasi; artikel yang melampaui anggaran tetap `pending`.
- Validasi respons JSON dan taxonomy sebelum menulis Gold; beri status gagal untuk ditinjau. Jangan menganggap analisis mock sebagai hasil model berbayar.
- **Selesai jika:** laporan dihasilkan dari data Gold dan pemrosesan ulang artikel yang sama tidak memanggil API lagi.

### 6. Replikasi PostgreSQL sebagai pekerjaan terpisah

- Bronze, Silver, dan Gold adalah lapisan pengolahan data. Ketiganya tidak otomatis menjadi pasangan primary/standby.
- Jika diperlukan standby untuk salah satu database, siapkan instance PostgreSQL lain untuk database tersebut, konfigurasi streaming WAL, autentikasi replikasi, base backup, dan pemantauan lag.
- Replikasi WAL tidak menggantikan task Bronze → Silver → Gold; transformasi tetap dijalankan oleh DAG.
- **Selesai jika:** standby menerima perubahan dan lag terukur, tanpa mengganggu DAG pengolahan data.

## Prioritas untuk uji besok

1. **Wajib:** skema Bronze/Silver aman, koneksi Airflow ke database, crawler → Bronze, preprocessing → Silver, dan DAG manual yang dapat diulang tanpa duplikasi.
2. **Jika waktu cukup:** laporan Gold lokal tanpa AI API agar keluaran analisis dapat diperlihatkan.
3. **Setelah uji dasar:** integrasi AI API dan replikasi WAL. Keduanya tidak perlu menghalangi pengujian pipeline Bronze → Silver.

## Skenario pemeriksaan penerimaan

- Run pertama: artikel baru masuk Bronze; data bersih dan flag AI muncul di Silver; jumlah sukses/gagal tercatat.
- Run kedua dengan URL yang sama: halaman detail lama dilewati; jumlah record Bronze dan Silver tidak bertambah.
- Artikel bukan AI: tetap ada di Bronze dan Silver dengan `is_ai_relevant = false`; tidak masuk analisis AI.
- Record dengan isi/tanggal bermasalah: tercatat alasan kegagalannya; artikel lain tetap diproses.
- Database sementara tidak tersedia: task gagal dengan jelas dan dapat diulang tanpa duplikasi setelah koneksi pulih.
- Bila AI API belum dikonfigurasi: DAG tidak melakukan request berbayar dan status analisis dijelaskan sebagai lokal atau pending.

## Status kesiapan

Status sebelum implementasi dimulai: **pipeline penuh belum siap dijalankan**. Status terbaru setelah penerapan dan pemeriksaan dicatat pada bagian “Status penerapan terkini” di akhir dokumen ini.

## Spesifikasi teknis untuk implementasi

Bagian berikut mendefinisikan kontrak implementasi. Bagian “Status penerapan terkini” membedakan kontrak yang sudah diterapkan dari pekerjaan yang menunggu keputusan provider API atau kebutuhan replikasi.

### A. Struktur berkas yang dituju

```text
cnbc_indonesia_crawler/
├─ dags/
│  ├─ dags.py                 # orkestrasi task, tanpa logika transformasi
│  └─ script/
│     ├─ crawler.py           # discovery dan ekstraksi artikel
│     ├─ repository.py        # koneksi dan query Bronze/Silver/Gold
│     ├─ preprocessing.py     # fungsi murni raw -> clean
│     ├─ relevance.py         # aturan dan versi klasifikasi AI
│     ├─ analysis.py          # adapter mock dan, nanti, adapter API
│     ├─ report.py            # agregasi Gold dan ekspor laporan
│     └─ main.py              # callable untuk task Airflow dan CLI
├─ db/
│  ├─ docker-compose.yaml
│  └─ init/                   # DDL idempotent per database
├─ Dockerfile                 # image Airflow dengan dependensi Python
├─ requirements.txt
├─ .env.example               # nama variabel dan contoh nonrahasia
└─ README.md                  # cara setup dan menjalankan satu run
```

File `result.json` yang sudah ada adalah **data contoh yang harus dipertahankan**. Jangan menjadikannya fixture yang otomatis diimpor saat startup: ia mungkin berisi artikel berulang dan belum tentu memenuhi aturan kualitas baru. Sediakan perintah impor terpisah bila data historis itu perlu dipindah ke Bronze.

### B. Kontrak record dan skema database

Gunakan satu nama kolom untuk setiap konsep di seluruh kode. Pilih `url`, bukan variasi `urls` yang ada pada skema lama. Normalisasi URL sebelum hash: scheme dan host konsisten, hapus fragment dan query pelacakan, serta slash penutup. `urlhash = md5(canonical_url.encode('utf-8')).hexdigest()` hanya identitas URL; perubahan isi artikel ditandai dengan `content_hash = sha256(content_raw.encode('utf-8')).hexdigest()`.

**Bronze — `articles_raw`:**

| Kolom | Tipe/aturan | Kegunaan |
| --- | --- | --- |
| `urlhash` | `CHAR(32) PRIMARY KEY` | Identitas URL untuk deduplikasi. |
| `url` | `TEXT NOT NULL UNIQUE` | URL kanonis. |
| `source` | `TEXT NOT NULL DEFAULT 'cnbc_indonesia'` | Asal artikel. |
| `title_raw`, `content_raw` | `TEXT NOT NULL` | Hasil ekstraksi tanpa pembersihan analitis. |
| `published_raw` | `TEXT` | Nilai sumber untuk audit bila parsing tanggal gagal. |
| `tag_raw`, `author_raw` | `TEXT` | Field sumber, boleh kosong. |
| `raw_payload` | `JSONB NOT NULL` | Seluruh field hasil ekstraksi dan metadata yang tersedia. |
| `content_hash` | `CHAR(64) NOT NULL` | Deteksi perubahan isi dan kunci cache analisis. |
| `crawled_at` | `TIMESTAMPTZ NOT NULL DEFAULT now()` | Waktu pengambilan. |

**Silver — `articles_clean`:** `urlhash CHAR(32) PRIMARY KEY`, `url TEXT NOT NULL`, `title TEXT NOT NULL`, `content_clean TEXT NOT NULL`, `published_at TIMESTAMPTZ NULL`, `tag TEXT[]`, `author TEXT`, `is_ai_relevant BOOLEAN NOT NULL`, `relevance_signals JSONB NOT NULL DEFAULT '[]'`, `content_hash CHAR(64) NOT NULL`, `preprocessing_version TEXT NOT NULL`, `processed_at TIMESTAMPTZ NOT NULL DEFAULT now()`. Simpan artikel bukan AI dengan flag `false` untuk audit, tetapi keluarkan dari antrean analisis AI.

**Gold — `article_analysis`:** `urlhash CHAR(32)`, `content_hash CHAR(64)`, `analysis_version TEXT`, `model_name TEXT`, `taxonomy_version TEXT`, `topics JSONB`, `sentiment TEXT`, `entities JSONB`, `summary TEXT`, `needs_review BOOLEAN`, `input_tokens INTEGER`, `output_tokens INTEGER`, `estimated_cost_usd NUMERIC`, `analyzed_at TIMESTAMPTZ`. Gunakan unique key gabungan `(urlhash, content_hash, analysis_version, model_name, taxonomy_version)` agar reanalisis versi baru tidak menimpa riwayat secara diam-diam. Tambahkan tabel `analysis_jobs` atau status ekuivalen untuk `pending`, `completed`, `failed`, dan alasan kegagalan.

DDL Bronze lama memakai `DROP TABLE IF EXISTS articles` dan `urlhash VARCHAR` tanpa constraint. **Jangan jalankan ulang DDL lama pada volume yang berisi data.** Tulis migrasi eksplisit: inspeksi tabel lama, pindahkan data yang valid, selesaikan URL/hash ganda, baru pasang constraint. Skrip init Docker PostgreSQL hanya berjalan ketika volume pertama kali dibuat; perubahan skema berikutnya harus memakai migrasi yang dijalankan secara sadar.

### C. Urutan task dan batas transaksi

| Task | Input → output | Ketentuan berhasil dan gagal |
| --- | --- | --- |
| `crawl_to_bronze` | Halaman indeks CNBC → `articles_raw` | Cek hash yang sudah ada sebelum fetch detail; batch insert dengan `ON CONFLICT DO NOTHING`. Error satu artikel dicatat, kegagalan kategori/koneksi database membuat task gagal agar dapat diulang. |
| `preprocess_to_silver` | Bronze baru/versi lama → `articles_clean` | Transformasi tidak mengubah Bronze; upsert Silver satu artikel per hash. Catat record tidak valid dalam tabel/berkas error, jangan hilangkan diam-diam. |
| `analyze_to_gold` | Silver relevan dan belum dianalisis → Gold | Default `AI_ANALYSIS_MODE=mock` atau analisis lokal tanpa biaya. Mode `api` harus gagal cepat jika provider/model/key belum lengkap. Simpan status per artikel. |
| `build_report` | Gold → agregasi dan grafik | Hasil menyebut jumlah sampel, periode publikasi, mode analisis, taxonomy, dan waktu pembuatan. Jangan menyajikan mock sebagai hasil API. |

Setiap task membaca data dari database, bukan XCom artikel penuh atau file lokal worker. XCom hanya membawa metrik kecil: jumlah ditemukan, dilewati, berhasil, gagal, dan ditulis. Gunakan transaksi per batch yang wajar; jika satu batch gagal, rollback batch itu dan log artikel penyebabnya. `max_active_runs=1` pada tahap awal menghindari dua run crawler bersamaan. Task downstream hanya bergantung pada sukses upstream; retry Airflow tidak boleh menggandakan data.

**Urutan dalam `crawl_to_bronze`:** baca hash Bronze → ambil halaman indeks → kanonisasi/deduplikasi URL → ambil detail URL baru → ekstrak field sumber → validasi minimal (`url`, `title_raw`, `content_raw`) → insert Bronze → catat metrik. Parsing HTML dan penghilangan elemen nonartikel diperlukan untuk ekstraksi; aturan seperti normalisasi Unicode, penghapusan kalimat boilerplate, dan filter AI dipindahkan ke tahap Silver. Jika `articleBody` JSON-LD tersedia, simpan nilainya dalam `raw_payload` agar ekstraksi dapat diaudit.

### D. Aturan preprocessing dan relevansi

Tentukan versi aturan, misalnya `preprocessing_version = 'v1'`. Proses `content_raw` secara deterministik: normalisasi Unicode NFKC jika cocok untuk teks Indonesia; normalisasi whitespace dan newline; hilangkan boilerplate berdasarkan pola terbatas; pertahankan paragraf atau batas kalimat agar konteks analisis tidak hilang. Pisahkan tag menjadi daftar, hapus nilai kosong dan duplikat, serta parse tanggal sumber ke `TIMESTAMPTZ` dengan timezone yang benar. Jika tanggal tidak bisa dibaca, simpan `published_at = NULL`, catat masalah kualitas, dan jangan mengarang tanggal publikasi.

Perbaiki fungsi `preprocessing.py` yang sekarang: loop pengecualian berpotensi menambahkan kalimat yang sama berkali-kali. Satu kalimat hanya boleh ditambahkan jika **tidak cocok dengan semua** pola pengecualian. Aturan relevansi dari `main.py` dipindah ke `relevance.py` dan diberi versi. Pertahankan logika dasar yang dapat dijelaskan: sinyal pada judul, atau sedikitnya dua pola berbeda pada isi. Simpan pola yang cocok sebagai `relevance_signals`; lakukan pemeriksaan manual pada sampel positif dan negatif sebelum menyimpulkan kualitas filter.

### E. Docker, dependensi, dan konfigurasi

- Buat image Airflow dari versi yang dipakai Compose, lalu instal `requirements.txt` saat build. Tambahkan `psycopg2-binary`, dan paket grafik hanya bila task laporan membutuhkannya. Hindari instalasi `_PIP_ADDITIONAL_REQUIREMENTS` saat setiap container start.
- Airflow PostgreSQL pada `docker-compose.yaml` adalah **metadata Airflow**, bukan database Bronze. Tiga database data pada `db/docker-compose.yaml` berada di Compose terpisah. Hubungkan kedua stack ke satu Docker network bernama, lalu gunakan hostname service/container database pada worker. `localhost` dari container menunjuk ke container itu sendiri.
- Beri nama dan port yang tidak bentrok; cek container/volume yang sudah ada sebelum menjalankan stack. Jangan menjalankan dua Compose dengan nama container global sama.
- Sediakan `.env.example` berisi `BRONZE_DB_HOST/PORT/NAME/USER/PASSWORD`, padanan SILVER/GOLD, `CNBC_CATEGORY`, `CNBC_PAGES`, `CNBC_MAX_ARTICLES`, `CRAWL_DELAY`, `AI_ANALYSIS_MODE`, `ANALYSIS_OUTPUT_DIR`. File `.env` aktual tetap diabaikan Git. Jangan simpan sandi contoh sebagai nilai produksi di kode.
- Gunakan volume untuk laporan bila perlu diakses dari host. Pastikan UID Airflow dapat menulis ke lokasi tersebut. Jangan bergantung pada `result.json` di filesystem worker sebagai media pertukaran antar-task.
- Ubah `restart: always` ke kebijakan yang sesuai kebutuhan lokal (misalnya `no`) agar container tidak otomatis hidup setiap Docker Engine dimulai; untuk produksi tentukan kebijakan terpisah.

### F. Mode AI API dan batas biaya

Mode default tetap lokal/mock. Adapter Groq memakai chat completions dan JSON Schema; sebelum request berbayar, pastikan artikel Silver valid dan relevan, cek cache memakai `content_hash + provider/model + prompt_version + taxonomy_version`, estimasikan ukuran input, batasi panjang teks, lalu cek batas artikel per run dan anggaran harian. Setelah respons, validasi JSON, taxonomy, dan tipe field; catat token aktual dan estimasi biaya memakai tarif yang dikonfigurasi. API usage dicatat meski respons gagal divalidasi agar biaya tetap terlihat.

Konfigurasi API: `AI_PROVIDER`, `AI_MODEL`, `AI_API_KEY`, `AI_PROMPT_VERSION`, `TAXONOMY_VERSION`, `AI_MAX_INPUT_TOKENS`, `AI_MAX_OUTPUT_TOKENS`, `AI_MAX_ARTICLES_PER_RUN`, `AI_DAILY_BUDGET_USD`, rate limit, retry maksimum, serta harga input/output per juta token. Saat anggaran habis, hentikan request berikutnya dan biarkan artikel tetap `pending`. Timeout tidak di-retry otomatis karena hasil request sebelumnya bisa tidak diketahui.

### G. Verifikasi dan kriteria siap uji

1. **Pemeriksaan statis:** seluruh modul Python dapat diimpor dalam image Airflow; DAG terparse tanpa error; `docker compose config` untuk kedua stack berhasil.
2. **Database:** migrasi berhasil di volume kosong dan volume yang sudah ada; constraint URL/hash unik aktif; dari worker ketiga database bisa dihubungi tanpa memakai `localhost`.
3. **Crawler terkendali:** jalankan satu halaman dan batas kecil terlebih dahulu; log URL ditemukan, status HTTP, ekstraksi, dan jumlah masuk Bronze. Kegagalan karena perubahan HTML/anti-bot harus terlihat jelas, bukan dianggap hasil nol yang sukses.
4. **Idempotensi:** jalankan DAG yang sama dua kali; run kedua tidak mengambil detail URL lama dan tidak menambah duplikat Bronze/Silver/Gold. Run ketiga setelah menambah satu fixture artikel hanya menambah satu artikel.
5. **Kualitas data:** cek manual beberapa record Bronze vs Silver: isi mentah tetap tersedia, isi bersih wajar, tanggal benar, tag/penulis tidak tertukar, dan artikel bukan AI tidak masuk analisis AI.
6. **Ketahanan:** simulasikan satu respons HTTP gagal dan satu record invalid; task mencatat error, artikel lain tetap berjalan, retry berikutnya aman. Uji putus koneksi database sebelum menyatakan pipeline siap.
7. **Laporan:** grafik/ringkasan dibuat dari Gold dan menampilkan ukuran sampel. Jika mode mock, label mock terlihat; jika belum ada Gold, tampilkan kondisi kosong yang jelas.

**Definisi siap untuk uji besok:** kedua Compose dapat dinyalakan, DAG dapat dijalankan manual sampai Silver pada mode tanpa API, record Bronze/Silver benar, run ulang idempotent, dan perintah setup serta verifikasi tercatat di README. Gold lokal dan replikasi WAL adalah tahap lanjutan bila waktu tidak cukup. Status pada dokumen ini tetap **belum siap** sampai pemeriksaan tersebut benar-benar dilakukan.

## Status penerapan terkini

### Selesai dan telah diperiksa

- Airflow image `cnbc-airflow:3.3.2` dibuat dengan Python 3.13 dan dependensi crawler, PostgreSQL, serta grafik.
- Tiga database data berjalan pada Docker network bersama `cnbc_pipeline_net`; koneksi worker memakai hostname `bronze`, `silver`, dan `gold` serta port internal 5432.
- Setup menerapkan DDL `CREATE ... IF NOT EXISTS`, migrasi data legacy bersifat copy-only, dan tabel sumber lama tidak dihapus. File `result.json` lama tetap dipertahankan.
- DAG `cnbc_indonesia_pipeline` mengorkestrasi empat task dan memiliki jadwal otomatis WIB. Import-error list kosong; seluruh task lulus pada uji manual lokal dan smoke run VPS.
- Run nyata dari CNBC berhasil menambah record Bronze, menjalankan Silver dan analisis lokal Gold, serta menghasilkan JSON/CSV/PNG report.
- Pemeriksaan terakhir: 146 record Bronze dan 146 Silver dengan seluruh hash unik; 26 artikel relevan masuk Gold; 26 status analisis tercatat selesai. Laporan menyebut ukuran sampel dan mode `local_keyword_mock_v1`.
- Kedua konfigurasi Docker Compose dan kompilasi modul Python lulus.

### Belum diterapkan atau bersyarat

- Provider Groq dan model `openai/gpt-oss-20b` telah dikonfigurasi; adapter API menggunakan chat completions, JSON schema ketat, cache berdasarkan hash/model/prompt/taxonomy, batas input/output, rate limit, retry terbatas, dan pencatatan token/biaya. `.env.example` memakai budget `0` sebagai default aman; VPS memakai budget aplikasi `$0,01` per hari.
- Streaming replication WAL primary/standby tidak diaktifkan. Tiga container saat ini mewakili lapisan Bronze/Silver/Gold, bukan primary dan standby. Replikasi tetap pekerjaan infrastruktur terpisah jika ketersediaan/failover menjadi kebutuhan.
- Filter kata kunci AI dan analisis/sentimen lokal adalah baseline yang dapat dijelaskan dan membutuhkan review sampel. Angka mock bukan temuan model AI tervalidasi.

Dengan cakupan ini, **workflow tanpa API siap untuk uji manual**. Uji live yang sudah dilakukan bukan jaminan CNBC selalu dapat diakses; bila situs memblokir/merombak HTML, task akan mencatat kegagalan dan perlu diperiksa.

### Jadwal crawling yang diterapkan

DAG `cnbc_indonesia_pipeline` dijadwalkan otomatis setiap hari pukul **00.00, 06.00, 12.00, dan 18.00 WIB** menggunakan timezone `Asia/Jakarta` dan cron `0 0,6,12,18 * * *`. `catchup=False` mencegah run historis menumpuk setelah scheduler berhenti. DAG tetap bisa dipicu manual. Pastikan DAG dalam keadaan **unpaused** agar jadwal otomatis berjalan; deduplikasi URL yang sudah ada tetap berlaku pada setiap run.

### Deployment VPS

- Proyek dipasang di `/home/yapuss/cnbc_indonesia_crawler` pada VPS Ubuntu dan berjalan dengan Docker Compose.
- Tiga database layer dan Airflow sehat. Data lokal dimigrasikan ke VPS; pemeriksaan setelah migrasi menunjukkan 177 Bronze, 177 Silver, 51 Gold, dan 25 catatan penggunaan API.
- Smoke run VPS berhasil pada semua task: crawl, preprocessing, analisis, dan pembuatan laporan. Run itu menambahkan 9 record ke Bronze/Silver. Dua pekerjaan analisis AI tetap `pending` karena batas harian hampir tercapai; ledger tidak bertambah pada smoke run.
- Endpoint UI adalah `http://100.88.221.38:8080` dan hanya terikat pada IP Tailscale VPS. Port database hanya bind ke loopback VPS dan diakses laptop lewat SSH tunnel. Kredensial admin dan rahasia khusus VPS tersimpan di `.env` remote dengan permission `0600`.
- Overlay VPS mengatur restart otomatis setelah reboot serta membatasi worker Celery menjadi dua proses. DAG VPS aktif; DAG lokal dijeda untuk mencegah crawl dan penggunaan API berjalan ganda.

### Insiden data domain eksternal (18 November 2026)

- **Gejala:** database VPS memuat URL `gizmologi.id` dengan `source='cnbc_indonesia'`.
- **Akar masalah:** record tersebut ditandai `legacy_import=true` dan berasal dari impor database lama. Label source diisi dengan nilai default CNBC; nilai itu tidak memvalidasi host URL. Bukan hasil penemuan artikel baru dari crawler saat ini.
- **Pencegahan:** crawler memeriksa host tepat terhadap `cnbcindonesia.com` dan `www.cnbcindonesia.com` pada discovery dan detail; repository menolak URL eksternal pada persist Bronze dan Silver; kedua jalur migrasi legacy menerapkan filter hostname yang sama.
- **Remediasi selesai:** 96 record non-CNBC dihapus dari Bronze dan Silver, 26 analisis Gold, 13 job, serta 14 error terkait dihapus. Backup sebelum pembersihan tersimpan di `/home/yapuss/cnbc_backups/20261118T072453Z_{bronze,silver,gold}.dump`. `result.json` dan laporan dibangun ulang. Ledger `api_usage` dipertahankan.
- **Migrasi hasil mock ke Groq:** 13 record `local_keyword_mock_v1` dihapus dari Gold; hasil Groq yang sudah ada untuk artikel tersebut digunakan. Pemeriksaan final menemukan 17 baris Gold, semuanya `groq:openai/gpt-oss-20b`, dan 17 job selesai. Laporan kini menyertakan jumlah hasil per model. Script migrasi mengecek hasil Groq dengan hash artikel yang sama sebelum membuat panggilan API baru.
- **Verifikasi akhir:** VPS memiliki 139 Bronze, 139 Silver, 17 Gold; tidak ada URL non-CNBC pada Bronze/Silver. Ledger menyimpan 43 request berbiaya USD 0.014298 sepanjang waktu; penggunaan pada 18 November USD 0.004726, di bawah budget harian USD 0.01. DAG diaktifkan kembali setelah verifikasi.
- **Catatan biaya migrasi:** karena pemeriksaan hasil Groq yang sudah ada belum diterapkan saat migrasi pertama, 13 request Groq tambahan sempat dikirim untuk artikel yang ternyata sudah memiliki hasil Groq. Biaya tambahannya sekitar USD 0.003367; tetap tercatat di ledger dan total harian tetap di bawah budget. Script migrasi telah diperbaiki agar hasil dengan hash yang sama digunakan kembali tanpa request berulang.
- Jangan menafsirkan kolom `source` sebagai validasi asal penerbit; selalu validasi domain URL.
