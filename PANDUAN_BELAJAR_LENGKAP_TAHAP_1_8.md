# Panduan Belajar Lengkap Proyek Akhir Big Data (Tahap 1 s.d. Tahap 8)

**Identitas Proyek:**
- **Nama:** Angger Naufal Abror
- **NPM:** `2505060020` (`SEED = 60020`)
- **Varian:** `VARIAN 0` (`2505060020 mod 4 = 0` -> **Fokus Analisis Pembatalan Pesanan & Logistik**)
- **Studi Kasus:** *TidarMart Data Platform: Analitik Big Data End-to-End pada Resource Terbatas (RAM VM ~4 GB)*
- **File Notebook:** `2505060020_AnggerNaufalAbror_Proyek.ipynb`

> **Cara Pakai Panduan Ini:**
> Baca berurutan sambil sesekali melirik notebook kamu. Setiap tahap sudah dibedah menjadi: **(1) Inti Cerita**, **(2) Penjelasan Kode per Baris/Fungsi**, **(3) Cara Baca Output & Angka**, dan **(4) Jawaban Siap Ucap kalau Ditanya Dosen**.

---

## Gambaran Besar Alur Proyek (1 Menit Pemanasan)

Bayangkan TidarMart punya jutaan data transaksi e-commerce yang masih kotor dan tersebar dalam berbagai format (CSV & JSON). Alur kerja kita dari Tahap 1 sampai 8 itu seperti pabrik pengolahan data:
1. **Tahap 1 (HDFS):** Menaruh semua bahan mentah ke gudang penyimpanan terdistribusi (`HDFS`).
2. **Tahap 2 (Profiling):** Mengecek seberapa kotor datanya pakai PySpark (*duplikat, kosong, harga minus, qty ngaco, nama kota beda huruf besar/kecil*).
3. **Tahap 3 (ETL & Parquet):** Mencuci bersih datanya, menambah kolom bantu, lalu menyimpannya ke format hemat ruang & cepat (`Parquet`).
4. **Tahap 4 (Analitik Batch):** Menggali laporan bisnis & mencari biang kerok pembatalan pesanan (**Varian 0**) pakai DataFrame, *Broadcast Join*, *Window Function*, dan *Spark SQL*.
5. **Tahap 5 (MongoDB):** Menyimpan katalog produk yang strukturnya beda-beda tiap kategori & "Profil Pelanggan 360" ke database NoSQL dokumen (`MongoDB`) + uji kecepatan `Index`.
6. **Tahap 6 (Structured Streaming):** Memantau transaksi baru yang masuk per berkas secara *real-time* (hitung omzet per jam & tangkap transaksi bernilai tidak wajar/anomali).
7. **Tahap 7 (MLlib):** Melatih 2 model Machine Learning: **Model 1** (menebak pesanan bakal batal atau tidak) dan **Model 3 K-Means** (mengelompokkan pelanggan berdasarkan RFM), lalu menyimpannya ke HDFS.
8. **Tahap 8 (Integrasi & Optimasi Resource):** Memasang model prediksi batal dari Tahap 7 langsung ke pipa *streaming* Tahap 6, menguji pengaturan memori/partisi Spark (`4` vs `200`) lewat **Spark UI (port 4040)**, lalu menutup dengan rekomendasi bisnis.

---

## TAHAP 1 – Penyimpanan Terdistribusi dan Ingesti (HDFS)

### 1. Inti Cerita
Sebelum data diolah PySpark, seluruh data mentah lokal dari folder `data_proyek/` dimasukkan ke **HDFS (Hadoop Distributed File System)** dengan struktur folder yang rapi, lalu dicek ukuran dan kesehatannya.

### 2. Bedah Kode Baris demi Baris (`Cell 2`, `Cell 3`, `Cell 4`)

#### A. Membuat Folder di HDFS (`Cell 2`)
```bash
!hdfs dfs -mkdir -p /tidarmart/raw/transaksi /tidarmart/raw/pelanggan /tidarmart/raw/produk /tidarmart/stream_input /tidarmart/curated /tidarmart/models
```
- Tanda seru **`!`** di awal baris artinya: menyuruh Jupyter menjalankan perintah terminal Linux/shell langsung dari dalam sel notebook (supaya buktinya terekam di notebook).
- **`hdfs dfs`**: memanggil perintah sistem file Hadoop.
- **`-mkdir -p`**: membuat folder beserta folder induknya sekaligus (`-p` = *parents*, jadi tidak error meskipun folder `/tidarmart` awalnya belum ada, atau kalau dijalankan ulang).
- Kita menyiapkan **6 ruang**:
  - `/tidarmart/raw/...` -> khusus data **mentah** (`transaksi`, `pelanggan`, `produk`).
  - `/tidarmart/stream_input` -> cadangan berkas simulasi *streaming*.
  - `/tidarmart/curated` -> tempat menyimpan data **bersih** Parquet nanti di Tahap 3.
  - `/tidarmart/models` -> tempat menyimpan **model ML** nanti di Tahap 7.

#### B. Mengunggah Data Lokal ke HDFS (`Cell 2`)
```bash
!hdfs dfs -put -f data_proyek/transaksi/*.csv /tidarmart/raw/transaksi/
!hdfs dfs -put -f data_proyek/pelanggan.json /tidarmart/raw/pelanggan/
!hdfs dfs -put -f data_proyek/produk.json /tidarmart/raw/produk/
!hdfs dfs -put -f data_proyek/stream_input/*.csv /tidarmart/stream_input/
```
- **`-put`**: menyalin file dari harddisk lokal Linux ke dalam HDFS.
- **`-f`** (*force*): kalau file-nya sudah ada di HDFS, langsung timpa saja supaya tidak muncul error *File exists* saat notebook di-*Restart & Run All*.

#### C. Mengecek Isi, Ukuran, Blok, dan Replikasi (`Cell 3` & `Cell 4`)
```bash
!hdfs dfs -ls -R /tidarmart
!hdfs dfs -du -h /tidarmart/stream_input
!hdfs dfs -du -h /tidarmart/raw
!hdfs fsck /tidarmart/raw -files -blocks
```
- **`-ls -R`**: menampilkan daftar seluruh isi folder `/tidarmart` secara rekursif (`-R` = sampai ke dalam sub-folder).
- **`-du -h`**: *disk usage human-readable* — menampilkan ukuran file dalam satuan yang enak dibaca manusia (`K` = Kilobyte, `M` = Megabyte), bukan deretan byte panjang.
- **`hdfs fsck ... -files -blocks`**: *file system check* — memeriksa kesehatan file di HDFS, dipecah jadi berapa blok, dan berapa faktor replikasinya.

### 3. Cara Baca Output & Angka Kunci Tahap 1
- Folder `stream_input`: berisi **20 file** (`stream_01.csv` s.d. `stream_20.csv`), masing-masing berukuran ~**479–480 KB**.
- Folder `raw`:
  - `pelanggan` = **6.0 MB**
  - `produk` = **681.6 KB**
  - `transaksi` = **187.2 MB** (4 file CSV besar)
- Hasil `hdfs fsck`:
  - `Status: HEALTHY` (tidak ada blok rusak/hilang).
  - `Number of data-nodes: 1` (karena berjalan di 1 laptop/VM).
  - `Total files: 6` (4 CSV transaksi + 1 pelanggan.json + 1 produk.json), `Total blocks: 6` (rata-rata ukuran blok HDFS 128 MB, dan karena tiap file CSV ~47 MB < 128 MB, 1 file menjadi 1 blok).
  - `Default replication factor: 1`.

### 4. Jawaban Siap Ucap kalau Ditanya Dosen (Tahap 1)
- **Tanya:** *"Kenapa folder `raw` dan `curated` harus dipisah?"*
  - **Jawab:** Supaya data asli di `raw` tetap utuh sebagai *single source of truth*. Kalau kode pembersihan kita salah atau aturannya berubah, kita tinggal ulang proses dari `raw` ke `curated` tanpa kehilangan data asli. Selain itu, tahap analitik dan ML tinggal baca data matang di `curated` tanpa mengulang proses bersih-bersih.
- **Tanya:** *"Apa arti `replication = 1` di VM kamu dibanding server perusahaan asli?"*
  - **Jawab:** Di VM ini cuma ada 1 DataNode, jadi blok data hanya disimpan 1 salinan (tidak ada cadangan/*fault tolerance* — kalau disk rusak, data hilang). Di klaster produksi nyata, standarnya **replikasi = 3** di mesin berbeda supaya kalau 1 server mati, data tetap aman.

---

## TAHAP 2 – Profiling Kualitas Data (*Veracity* & *Variety*)

### 1. Inti Cerita
Kita menyalakan mesin PySpark dengan konfigurasi hemat RAM, membaca ketiga dataset dari HDFS, lalu mengaudit semua "penyakit" data mentah **tanpa mengubah isinya dulu**.

### 2. Bedah Kode Baris demi Baris (`Cell 8` s.d. `Cell 12`)

#### A. Membuat `SparkSession` Hemat Memori (`Cell 8`)
```python
spark = (SparkSession.builder
    .appName("TidarMart")
    .master("local[2]")
    .config("spark.driver.memory", "1536m")
    .config("spark.sql.shuffle.partitions", "4")
    .config("spark.sql.adaptive.enabled", "true")
    .getOrCreate())
```
Arti tiap baris konfigurasi wajib ini:
- **`.appName("TidarMart")`**: memberi nama aplikasi (muncul di Spark UI `localhost:4040`).
- **`.master("local[2]")`**: menjalankan Spark di mesin lokal dengan membatasi **2 thread/core CPU** supaya tidak memonopoli seluruh CPU VM.
- **`.config("spark.driver.memory", "1536m")`**: membatasi memori JVM Driver Spark maksimal **1,5 GB (1536 MB)** agar sisa RAM dari 4 GB tetap cukup untuk OS Linux, HDFS NameNode/DataNode, MongoDB, dan Jupyter.
- **`.config("spark.sql.shuffle.partitions", "4")`**: saat Spark melakukan `groupBy` atau `join` (*shuffle*), jumlah partisi dibatasi jadi **4** (bawaan Spark itu `200`, terlalu berat untuk 2 core & data ~2 juta baris).
- **`.config("spark.sql.adaptive.enabled", "true")`**: menyalakan **AQE (*Adaptive Query Execution*)**, fitur pintar Spark 3 yang otomatis mengoptimalkan rencana query dan menggabungkan partisi kecil saat runtime.
- **`.getOrCreate()`**: buat `SparkSession` baru kalau belum ada, atau pakai yang sudah aktif.

#### B. Skema Eksplisit `StructType` vs `inferSchema` (`Cell 8`)
```python
schema_pelanggan = StructType([
    StructField("pelanggan_id", IntegerType(), True), ...
])
schema_produk = StructType([
    ...,
    StructField("tags", ArrayType(StringType()), True),
])
```
- Untuk file JSON (`pelanggan.json` dan `produk.json`), kita mendefinisikan skema manual menggunakan **`StructType`** dan **`StructField(nama_kolom, tipe_data, boleh_null)`**.
- Kenapa di `produk.json` wajib eksplisit? Karena tiap kategori produk punya kolom yang berbeda-beda (ada yang punya `voltase`, ada yang tidak) dan ada kolom **`tags`** bertipe list/array teks (`ArrayType(StringType())`). Dengan skema eksplisit, semua kolom terpetakan rapi dan Spark tidak perlu memindai seluruh JSON dulu.
- Untuk `df_trx` (CSV transaksi), kita memakai `.option("header", True).option("inferSchema", True)`.
  - **Trade-off `inferSchema=True`**: Praktis karena tidak perlu mengetik 13 kolom manual, **tetapi** Spark harus membaca file CSV **2 kali** (bacaan pertama menebak tipe data, bacaan kedua memuat data), jadi sedikit lebih lambat dibanding skema manual.
- **`df_trx.cache()`**: menyimpan `df_trx` di memori setelah dibaca pertama kali, karena di Tahap 2 ini `df_trx` akan dihitung berkali-kali (`count`, cek null, kuantil, kota).

#### C. Menghitung Total Baris, Duplikat, Harga Negatif, dan % Null (`Cell 9`)
```python
total_baris = df_trx.count()
unik_order = df_trx.select(F.countDistinct("order_id")).collect()[0][0]
duplikat = total_baris - unik_order
harga_negatif = df_trx.filter(F.col("harga_satuan") < 0).count()
```
- **`F.countDistinct("order_id")`**: menghitung jumlah nomor pesanan yang benar-benar unik. Karena total baris `2.010.000` sedangkan `order_id` unik `2.000.000`, berarti ada **`10.000` baris duplikat**!
- Kenapa `.collect()[0][0]` di sini boleh dipakai? Karena hasil `select(countDistinct(...))` cuma **1 baris 1 kolom** (aturan proyek melarang `collect()`/`toPandas()` lebih dari 10.000 baris agar driver tidak OOM).
- Menghitung % kosong semua kolom sekaligus dengan *list comprehension*:
  ```python
  null_exprs = [
      F.round(F.count(F.when(F.col(c).isNull(), c)) / total_baris * 100, 3).alias(c)
      for c in df_trx.columns
  ]
  ```
  Artinya: untuk setiap kolom `c`, hitung berapa baris yang `isNull()`, bagi `total_baris`, kali 100, bulatkan 3 angka di belakang koma. Hasilnya: hanya **`qty` (`0.3%`)** dan **`harga_satuan` (`0.302%`)** yang punya nilai kosong; 11 kolom lainnya `0.0%`.

#### D. Deteksi Outlier `qty` dengan `approxQuantile` (`Cell 10`)
```python
kuantil_qty = df_trx.approxQuantile("qty", [0.0, 0.25, 0.5, 0.75, 0.95, 0.99, 0.999, 1.0], 0.001)
```
- **`approxQuantile(kolom, daftar_persentil, relativeError)`**: cara hemat memori di Big Data untuk mencari titik persentil tanpa mengurutkan seluruh 2 juta baris di satu tempat (`0.001` = toleransi galat 0,1% yang sangat akurat).
- Hasilnya: `[1.0, 2.0, 4.0, 6.0, 7.0, 7.0, 999.0, 999.0]`.
  - Cara bacanya: dari minimum (`0.0`) sampai persentil ke-99 (`0.99`), jumlah barang yang dibeli normalnya hanya **`1` sampai `7` unit**. Tapi di persentil `0.999` dan maksimum (`1.0`), angkanya tiba-tiba loncat ke **`999.0`**!
  - Saat difilter `qty > 10`, ketemu tepat **`1.040` baris outlier** bernilai `999`.

#### E. Variasi Penulisan `kota` (`Cell 11`)
```python
df_trx.groupBy("kota").count().orderBy("kota").show(50, truncate=False)
```
- Ditemukan **24 variasi penulisan** untuk 8 kota yang sebenarnya sama gara-gara huruf besar/kecil tidak konsisten: misalnya `KEBUMEN`, `Kebumen`, `kebumen` (masing-masing kota punya 3 versi: HURUF BESAR, Title Case, huruf kecil -> `8 x 3 = 24`). Kalau tidak diseragamkan, laporan per kota nanti terpecah jadi 3 baris per kota!

#### F. Profiling Pelanggan, Produk, & Array `tags` (`Cell 12`)
- Total `df_pelanggan`: **`50.000`** baris; total `df_produk`: **`5.000`** baris.
- Mengecek kelengkapan atribut opsional per kategori (`F.count(F.col(a)) / F.count("*") * 100` -> ingat, `F.count(kolom)` di SQL/Spark otomatis mengabaikan `NULL`!):
  - **Buku:** `penerbit` = `100%` (atribut lain `0%`)
  - **Elektronik:** `garansi_bulan` = `100%`, `voltase` = `100%`
  - **Fashion:** `ukuran` = `100%`, `bahan` = `100%`
  - **Makanan:** `kadaluarsa_hari` = `100%`
  - **Kesehatan, Olahraga, Otomotif, Rumah Tangga:** `0%` pada atribut spesifik di atas.
  - Ini bukti nyata karakteristik **Variety** (struktur semi-terstruktur yang beda-beda tiap kategori).
- Kolom **`tags`**: dimiliki oleh **`29.54%`** produk. Karena bentuknya array (misal `["promo", "lokal"]`), kita memakai **`F.explode("tags")`** untuk memecah isi list menjadi baris-baris tunggal sehingga bisa dihitung frekuensinya (`lokal`: 624, `baru`: 624, `promo`: 595, `impor`: 563, `terlaris`: 547).

---

## TAHAP 3 – ETL dan Penyimpanan Kolumnar (Parquet)

### 1. Inti Cerita
Semua kotoran data yang ditemukan di Tahap 2 kita bersihkan (*Transform*), kita tambahkan 4 kolom baru untuk kebutuhan analisis & ML, lalu disimpan ke HDFS dalam format kolumnar **Parquet** yang dipartisi per `bulan`.

### 2. Bedah Kode Baris demi Baris (`Cell 15`, `Cell 16`, `Cell 17`)

#### A. Lima Aturan Pembersihan Data (`Cell 15`)
```python
df_clean = (df_trx
    .dropDuplicates(["order_id"])
    .filter(F.col("qty").isNotNull() & F.col("harga_satuan").isNotNull())
    .filter(F.col("harga_satuan") > 0)
    .filter((F.col("qty") >= 1) & (F.col("qty") <= 10))
    .withColumn("kota", F.initcap(F.trim(F.col("kota"))))
)
```
Alasan tiap baris:
1. **`.dropDuplicates(["order_id"])`**: membuang 10.000 baris transaksi ganda supaya omzet tidak terhitung dua kali.
2. **`.filter(...isNotNull())`**: membuang baris yang `qty` atau `harga_satuan`-nya kosong karena tanpa salah satunya nilai transaksi tidak bisa dihitung secara valid (dan jumlahnya cuma ~0,3% tiap kolom).
3. **`.filter(harga_satuan > 0)`**: membuang 1.994 baris harga negatif/nol karena tidak masuk akal secara bisnis (bug input sistem).
4. **`.filter((qty >= 1) & (qty <= 10))`**: membuang 1.040 baris anomali ekstrem `qty = 999` (berdasarkan bukti kuantil Tahap 2 bahwa transaksi wajar berada di rentang 1–7) agar tidak merusak rata-rata dan total omzet.
5. **`F.initcap(F.trim(F.col("kota")))`**: `trim` menghapus spasi liar di kiri/kanan, lalu `initcap` mengubah huruf depan jadi kapital dan sisanya kecil (`"KEBUMEN"` & `"kebumen"` -> `"Kebumen"`), menyatukan 24 variasi menjadi **8 kota bersih**.

#### B. Empat Kolom Turunan (`Cell 15`)
```python
df_curated = (df_clean
    .withColumn("total_nilai", F.round(F.col("qty") * F.col("harga_satuan") * (1 - F.col("diskon_persen") / 100.0), 2))
    .withColumn("bulan", F.month(F.col("tanggal")))
    .withColumn("hari_dalam_minggu", F.dayofweek(F.col("tanggal")))
    .withColumn("flag_batal", F.when(F.col("status_pesanan") == "Dibatalkan", 1).otherwise(0))
)
```
- **`total_nilai`**: nilai bersih rupiah pesanan sesudah dipotong diskon (`qty * harga_satuan * (1 - diskon/100)`).
- **`bulan`**: mengambil angka bulan (`1` s.d. `6`) dari timestamp `tanggal`.
- **`hari_dalam_minggu`**: mengambil angka hari dalam seminggu (`1` = Minggu s.d. `7` = Sabtu di Spark).
- **`flag_batal`**: kolom angka biner (`1` kalau `"Dibatalkan"`, `0` kalau `"Selesai"` atau `"Dikembalikan"`). Kolom ini sangat memudahkan perhitungan persentase batal di Tahap 4 dan jadi target `label` ML di Tahap 7!

#### C. Menyimpan ke Parquet Berpartisi (`Cell 15`)
```python
df_curated.write.mode("overwrite").partitionBy("bulan").parquet(output_parquet)
```
- **`.mode("overwrite")`**: menimpa folder tujuan dengan aman saat di-run ulang.
- **`.partitionBy("bulan")`**: memecah penyimpanan fisik di HDFS menjadi sub-folder `bulan=1`, `bulan=2`, ..., `bulan=6`. Gunanya untuk ***Partition Pruning***: kalau nanti ada query yang cuma minta bulan Maret (`bulan = 3`), Spark langsung baca folder `bulan=3` saja tanpa menyentuh 5 bulan lainnya!

#### D. Benchmark CSV vs Parquet & Profil Sesudah Pembersihan (`Cell 16` & `Cell 17`)
- Ukuran di HDFS:
  - **CSV (Raw):** `187.2 MB`
  - **Parquet (Curated):** **`54.5 MB`** *(hemat ruang **~71%** atau 3,4x lebih kecil karena format kolumnar + kompresi bawaan Snappy!)*
- Hasil pembersihan (*Sebelum -> Sesudah*):
  - Total baris: `2,010,000` -> **`1,984,973`** baris bersih
  - Duplikat: `10,000` -> **`0`**
  - Nilai kosong (`qty`/`harga`): `0.3% / 0.302%` -> **`0`**
  - Harga `<= 0`: `1,994` -> **`0`**
  - Outlier `qty > 10`: `1,040` -> **`0`**
  - Variasi kota: `24` -> **`8`**

### 3. Jawaban Siap Ucap kalau Ditanya Dosen (Jebakan Tahap 3!)
- **Tanya:** *"Eh, di tabel kamu kok waktu eksekusi CSV (`0.51 detik`) sedikit lebih cepat dari Parquet (`0.86 detik`)? Katanya Parquet lebih cepat?"*
  - **Jawab (Jawaban Juara!):** *"Itu terjadi karena di Tahap 2 kita memanggil **`df_trx.cache()`**, Pak/Bu! Jadi saat benchmark di Tahap 3 dijalankan, data CSV `df_trx` sudah berada di dalam RAM (*warm memory cache*), sedangkan `df_parquet` baru pertama kali dibaca dari disk HDFS sekaligus membaca metadata dari 6 folder partisi (`bulan=1..6`). Kalau keduanya dibaca *cold* langsung dari disk tanpa cache, Parquet jauh lebih unggul karena ukurannya cuma **54,5 MB** dibanding CSV **187,2 MB** dan Parquet hanya membaca kolom yang dibutuhkan saja (*column pruning*)."*

---

## TAHAP 4 – Analitik Batch (DataFrame, Join, Window, Spark SQL, & Varian 0)

### 1. Inti Cerita
Dari data Parquet bersih (`1.984.973` baris), kita mengerjakan:
- **Analisis Inti A–E:** menghitung omzet riil, makanya khusus A–E kita memfilter **`df_selesai` (`status_pesanan == "Selesai"`)** supaya pesanan yang batal/retur tidak ikut dihitung sebagai pemasukan!
- **Pertanyaan Khusus VARIAN 0 (F, G, H):** membedah akar masalah pembatalan & logistik, makanya memakai **`df_parquet` penuh** (semua status pesanan) supaya kita bisa membandingkan pesanan yang batal vs tidak batal.

### 2. Bedah Lengkap Analisis A s.d. H (`Cell 19` s.d. `Cell 27`)

#### Analisis A: Omzet per Kategori per Kota & Strategi *Broadcast Join* (`Cell 19`)
```python
pelanggan_kecil = df_pelanggan.select("pelanggan_id", "membership")
produk_kecil = df_produk.select("produk_id", "nama_produk", "kategori")

df_join = (df_selesai
            .join(F.broadcast(produk_kecil), "produk_id", "inner")
            .join(F.broadcast(pelanggan_kecil), "pelanggan_id", "inner")
          )
```
- **Kenapa kolomnya dipilih dulu (`select`)?** Supaya ukuran tabel yang dikirim lewat memori sekecil mungkin.
- **Apa itu `F.broadcast(...)` (*Broadcast Hash Join*)?**
  - Tabel transaksi `df_selesai` itu raksasa (~1,58 juta baris), sedangkan `produk` cuma **5.000 baris** dan `pelanggan` cuma **50.000 baris**.
  - Tanpa `broadcast`, Spark bisa melakukan *Sort-Merge Join* yang mengacak-acak (*shuffle*) jutaan baris transaksi lewat jaringan/disk -> lambat & boros RAM.
  - Dengan `F.broadcast()`, Spark cukup mengirim salinan tabel kecil (`produk` & `pelanggan`) ke setiap worker, lalu langsung dicocokkan di memori tanpa menggeser tabel transaksi!
- **Hasil Bisnis A:** Kategori **Buku** menyumbang omzet tertinggi di berbagai kota, tertinggi di **Magelang (`Rp 31,87 miliar`)**.

#### Analisis B: Tren Omzet Bulanan & Pertumbuhan Pakai `lag` (`Cell 20`)
```python
w_bulan = Window.partitionBy(F.lit(1)).orderBy("bulan")
hasil_B = (omzet_bulanan
           .withColumn("omzet_bulan_lalu", F.lag("omzet", 1).over(w_bulan))
           .withColumn("pertruumbuhan_pct", F.round((F.col("omzet") - F.col("omzet_bulan_lalu")) / F.col("omzet_bulan_lalu") * 100, 2))
          )
```
- **`F.lag("omzet", 1).over(w_bulan)`**: mengintip nilai kolom `omzet` **1 baris sebelumnya** sesuai urutan `bulan`.
  - Di `bulan = 1`, `omzet_bulan_lalu` bernilai **`NULL`** karena tidak ada bulan 0.
  - Di `bulan = 2`, `omzet_bulan_lalu` berisi omzet bulan 1, lalu dihitung persentase naik/turunnya: `(omzet_sekarang - omzet_lalu) / omzet_lalu * 100`.
- **Kenapa pakai `Window.partitionBy(F.lit(1))`?** Kalau `Window.orderBy("bulan")` ditulis tanpa `partitionBy`, Spark mengeluarkan peringatan `WARN WindowExec: No Partition Defined for Window operation!`. `F.lit(1)` memberi nilai konstanta `1` agar semua 6 baris bulan berkumpul di satu partisi secara resmi tanpa warning.
- **Hasil Bisnis B:** Februari sempat turun **`-9.56%`**, bangkit di Maret (**`+10.4%`**), dan mencapai puncak tertinggi di **Mei (`Rp 302,10 miliar`, `+4.04%`)**.

#### Analisis C: Top 5 Produk Terlaris per Kota Pakai `dense_rank` (`Cell 21`)
```python
w_kota = Window.partitionBy("kota").orderBy(F.desc("omzet"))
hasil_C = (omzet_kota_produk
           .withColumn("peringkat", F.dense_rank().over(w_kota))
           .filter(F.col("peringkat") <= 5)
           .orderBy("kota", "peringkat"))
```
- **`partitionBy("kota")`**: membagi kotak perhitungan per masing-masing kota (jadi peringkat 1 dihitung sendiri untuk Kebumen, sendiri untuk Magelang, dst.).
- **`orderBy(F.desc("omzet"))`**: diurutkan dari omzet terbesar ke terkecil.
- **`F.dense_rank()`**: memberi nomor peringkat `1, 2, 3, ...`. Bedanya dengan `rank()` biasa: kalau ada 2 produk seri di juara 1, `dense_rank()` memberi nomor `1, 1, 2` (tidak melompati angka 2), sedangkan `rank()` memberi `1, 1, 3`.
- **Hasil Bisnis C:** Produk juara tiap kota berbeda-beda (Kebumen #1 `Fashion-2585`, Magelang #1 `Rumah Tangga-2699`, Purworejo #1 `Kesehatan-2736`), jadi stok gudang harus menyesuaikan selera lokal.

#### Analisis D: Omzet Kumulatif & Rata-Rata Bergerak 7 Hari Pakai `rowsBetween` (`Cell 22`)
```python
w_kumulatif = Window.partitionBy("kategori").orderBy("tgl").rowsBetween(Window.unboundedPreceding, 0)
w_ma7 = Window.partitionBy("kategori").orderBy("tgl").rowsBetween(-6, 0)
```
- Di dalam `rowsBetween(awal, akhir)`, angka **`0`** artinya **baris hari ini**, angka negatif artinya **mundur ke hari-hari sebelumnya**:
  - **`rowsBetween(Window.unboundedPreceding, 0)`** + `F.sum("omzet_harian")`: menjumlahkan terus dari tanggal paling awal (`unboundedPreceding`) sampai hari ini (`0`). Itulah ***Running Total* (Omzet Kumulatif)**.
  - **`rowsBetween(-6, 0)`** + `F.avg("omzet_harian")`: menghitung rata-rata dari **6 hari ke belakang ditambah hari ini** (total **7 hari**). Itulah ***7-Day Moving Average*** untuk menghaluskan grafik harian yang naik-turun.

#### Analisis E: Spark SQL vs DataFrame API & `explain()` (`Cell 23`)
```python
df_selesai.createOrReplaceTempView("transaksi")
hasil_E_sql = spark.sql(""" WITH bulanan AS (...) SELECT bulan, omzet, LAG(omzet, 1) OVER (...) ... """)
```
- **`createOrReplaceTempView("transaksi")`**: mendaftarkan DataFrame `df_selesai` sebagai tabel virtual sementara bernama `"transaksi"` supaya bisa di-query memakai bahasa SQL standar.
- **`hasil_B.collect() == hasil_E_sql.collect()`** menghasilkan **`True`** (100% identik!).
- **Cara baca `.explain()`**: Menampilkan *Physical Plan* (rencana kerja mesin Spark di balik layar). Terlihat baik DataFrame API (B) maupun Spark SQL (E) sama-sama diterjemahkan oleh **Catalyst Optimizer** menjadi tahapan fisik yang identik: `FileScan parquet` -> `HashAggregate` -> `Exchange` -> `Sort` -> `Window [lag...]`. Kesimpulannya: mau tulis pakai gaya Python DataFrame atau gaya SQL, kecepatannya di Spark **sama persis**!

#### Analisis F (Khusus VARIAN 0): Pembatalan per Lama Kirim, Metode Bayar, & Kota (`Cell 24`)
```python
F.round(F.avg("flag_batal") * 100, 2).alias("persen_batal")
```
- **Trik penting:** Kenapa `F.avg("flag_batal") * 100` langsung menghasilkan persentase pembatalan? Karena isi `flag_batal` cuma `1` (batal) dan `0` (tidak batal). Kalau dari 10 pesanan ada 3 yang bernilai `1`, rata-ratanya `3/10 = 0.30` -> dikali 100 = **`30%`**!
- **Hasil F1 (`lama_kirim_hari` & `metode_pembayaran`):**
  - Makin lama pengiriman (dari 1 hari ke 5 hari), persentase batal naik terus di semua metode bayar.
  - Metode **COD (Bayar di Tempat)** selalu ~9–10 poin persen lebih tinggi tingkat batalnya daripada E-Wallet, Transfer Bank, atau Kartu Kredit! Pada lama kirim 5 hari, batal COD tembus **`31.47%`** (sedangkan non-COD ~21%).
- **Hasil F2 (`kota` & `metode_pembayaran`):**
  - Peringkat 1 sampai 8 kombinasi paling sering batal di TidarMart **semuanya adalah COD**!
  - Tertinggi #1 adalah **`Kebumen - COD` (`29.42%`)**, disusul **`Yogyakarta - COD` (`28.79%`)** dan **`Solo - COD` (`28.41%`)**.

#### Analisis G (Khusus VARIAN 0): Bucket Jarak Pengiriman & Grafik (`Cell 25`)
```python
.withColumn("bucket_jarak",
    F.when(F.col("jarak_km") < 50, "< 50 km")
     .when(F.col("jarak_km") < 80, "50 - 79 km")
     .when(F.col("jarak_km") < 110, "80 - 109 km")
     .when(F.col("jarak_km") < 140, "110 - 139 km")
     .otherwise(">= 140 km"))
```
- **Kenapa kita buat kolom kedua bernama `urutan` (`1` sampai `5`)?** Karena kalau diurutkan berdasarkan teks `bucket_jarak`, urutan abjad komputer akan mengacaukannya (`"110 - 139 km"` muncul duluan sebelum `"50 - 79 km"`!). Dengan `orderBy("urutan")`, grafik garis `matplotlib` rapi dari jarak terdekat ke terjauh.
- **Kenapa `hasil_G.toPandas()` di sini boleh?** Karena `hasil_G` sudah diringkas (`groupBy`) menjadi cuma **5 baris**!
- **Hasil G:** Pembatalan naik lurus seiring jarak:
  - `< 50 km`: **`17.46%`**
  - `50 - 79 km`: **`18.70%`**
  - `80 - 109 km`: **`20.04%`** *(mulai menembus ambang psikologis 20%!)*
  - `110 - 139 km`: **`21.41%`**
  - `>= 140 km`: **`22.46%`**

#### Analisis H (Khusus VARIAN 0): Estimasi Omzet Hilang per Kota (`Cell 26`)
- Memfilter `flag_batal == 1` lalu menjumlahkan `total_nilai` per kota.
- **Top 3 Kota Paling Merugi Akibat Pembatalan:**
  1. **Kebumen:** **`Rp 66,68 miliar`** hilang (dari `54.100` pesanan batal)
  2. **Yogyakarta:** **`Rp 65,02 miliar`** hilang (dari `52.610` pesanan batal)
  3. **Solo:** **`Rp 64,08 miliar`** hilang (dari `51.672` pesanan batal)

---

## TAHAP 5 – Penyimpanan NoSQL (MongoDB)

### 1. Inti Cerita
Data yang bentuknya fleksibel per item (`produk`) dan data ringkasan per satu orang pelanggan (`profil_pelanggan` / *Customer 360*) kita masukkan ke database dokumen **MongoDB (`tidarmart`)** untuk melayani kebutuhan aplikasi operasional yang butuh baca cepat per ID.

### 2. Bedah Kode Baris demi Baris (`Cell 29`, `Cell 30`, `Cell 31`)

#### A. Koneksi, Reset Koleksi, & Batch Insert (`Cell 29`)
```python
client = MongoClient("mongodb://localhost:27017/")
db = client["tidarmart"]
db["pelanggan"].drop()
db["produk"].drop()
db["profil_pelanggan"].drop()
```
- **Kenapa di-`.drop()` dulu di awal?** Supaya saat notebook dijalankan ulang (*re-run*), datanya bersih dari nol dan tidak jadi dobel (misal 50.000 malah jadi 100.000).
- **Kenapa memasukkan `pelanggan` (50.000 dokumen) & `profil_pelanggan` (49.345 dokumen) pakai `toLocalIterator()` + potongan `batch` 5.000 dokumen (`insert_many`)?**
  1. **`toLocalIterator()`**: menarik baris dari Spark ke Python secara bertahap per partisi (hemat RAM, tidak menumpuk semua di memori sekaligus seperti `.collect()`).
  2. **`insert_many(batch)` per 5.000 dokumen**: jauh lebih cepat daripada `insert_one()` 50.000 kali bolak-balik jaringan, tapi juga tidak terlalu besar dalam sekali kirim.
- **Trik pada koleksi `produk`:**
  ```python
  docs_produk = [
      {k: v for k, v in row.asDict().items() if v is not None}
      for row in df_produk.toLocalIterator()
  ]
  ```
  Bagian **`if v is not None`** membuang semua kolom kosong! Jadi dokumen produk Buku hanya menyimpan `penerbit` (tanpa menyimpan `"voltase": None`), dan Elektronik hanya menyimpan `garansi_bulan` & `voltase`. Inilah keunggulan skema fleksibel (*schemaless*) MongoDB.

#### B. Membangun "Profil Pelanggan 360" & Konversi Tipe Native (`Cell 30`)
- Dari Spark (`df_parquet` join `df_produk`), kita merangkum tiap `pelanggan_id` menjadi 4 informasi penting:
  1. `jumlah_pesanan`
  2. `total_belanja`
  3. `tingkat_pembatalan` (%)
  4. `kategori_favorit` -> dicari dengan menghitung kategori yang paling sering dibeli pelanggan itu lalu diambil peringkat 1 pakai `F.row_number().over(w_fav) == 1`.
- Total terbentuk **`49.345` dokumen** `profil_pelanggan` *(karena dari 50.000 pelanggan terdaftar di `pelanggan.json`, ada 49.345 pelanggan yang aktif memiliki transaksi bersih di `df_parquet`, sementara 655 pelanggan belum pernah bertransaksi)*.
- **Kenapa wajib dibungkus `int(...)`, `float(...)`, `str(...)` saat bikin dictionary `doc`?**
  Karena driver `pymongo` mengubah dictionary ke format biner BSON yang hanya mengenali tipe data asli (*native*) Python. Kalau kemasukan tipe angka NumPy (`numpy.int64` / `float64`), `pymongo` akan error `InvalidDocument: cannot encode object`!

#### C. Uji Kecepatan Tanpa Index vs Dengan Index (`Cell 30`)
```python
exp_tanpa = col_profil.find({"pelanggan_id": 12345}).explain()["executionStats"]
col_profil.create_index("pelanggan_id")
exp_dengan = col_profil.find({"pelanggan_id": 12345}).explain()["executionStats"]
```
Hasil di output notebook:
- **Tanpa Indeks:** `Stage: COLLSCAN` | `Docs diperiksa: 49345` | `Waktu (ms): 15` (atau ~14–15 ms).
  - Artinya: MongoDB terpaksa melakukan ***Collection Scan*** — membuka satu per satu seluruh **49.345** dokumen dari awal sampai akhir!
- **Dengan Indeks (`create_index("pelanggan_id")`):** `Stage: IXSCAN` | `Docs diperiksa: 0` | `Waktu (ms): 4`.
  - Artinya: MongoDB memakai ***Index Scan*** (struktur pohon B-Tree seperti daftar isi buku), langsung melompat mencari `pelanggan_id = 12345` dalam **4 ms**!
  - *(Catatan detail cerdas kalau dosen jeli melihat angka `Docs diperiksa: 0` dan `Hasil update_one pelanggan 12345: None` di sel berikutnya: kebetulan ID `12345` termasuk salah satu dari 655 pelanggan pasif yang belum punya transaksi di `profil_pelanggan`. Tanpa indeks, MongoDB harus membongkar semua 49.345 dokumen dulu baru sadar ID `12345` tidak ada; sedangkan dengan `IXSCAN`, indeks langsung tahu ID `12345` tidak ada tanpa perlu membuka 1 dokumen pun (`0 docs examined`)! Kalau ID yang dicari ada, `IXSCAN` hanya memeriksa tepat `1` dokumen).*

#### D. Lima Operasi Wajib MongoDB (`Cell 31`)
1. **Filter kombinasi `$gt` & `$in`:** pelanggan dengan `total_belanja > 10.000.000` (`$gt` = *greater than*) DAN `kategori_favorit` termasuk `["Elektronik", "Buku"]` (`$in`) -> **`8.634` pelanggan**.
2. **Query isi Array (`tags`):** `db["produk"].count_documents({"tags": "promo"})` -> MongoDB otomatis mencari kata `"promo"` di dalam list `tags` -> **`595` produk**.
3. **Operator `$exists`:** `{"garansi_bulan": {"$exists": True}}` -> mencari dokumen produk yang punya field `garansi_bulan` (karena tadi yang `None` sudah tidak disimpan) -> **`598` produk** (semua produk Elektronik).
4. **Update dokumen (`update_one` + `$set`):** menambahkan/mengubah satu field `"catatan": "Pelanggan Prioritas"` tanpa menimpa field lainnya.
5. **Aggregation Pipeline (`$match` -> `$group` -> `$sort`):** menyaring pelanggan yang belanja `>= 10` kali (`$match`), mengelompokkan per `$kategori_favorit` untuk menghitung jumlah pelanggan (`$sum: 1`) & rata-rata belanja (`$avg: "$total_belanja"`), lalu mengurutkan dari yang terbanyak (`$sort: -1`). Peringkat #1 adalah **Otomotif** (`5.290` pelanggan aktif).

### 3. Jawaban Siap Ucap kalau Ditanya Dosen (Tahap 5)
- **Tanya:** *"Kapan data ditaruh di Parquet/HDFS, dan kapan ditaruh di MongoDB?"*
  - **Jawab:** **Parquet/HDFS** dipakai untuk analitik *batch* skala besar yang menjumlahkan jutaan baris pada beberapa kolom (laporan bulanan, window function, training ML). Sedangkan **MongoDB** dipakai untuk kebutuhan operasional aplikasi yang butuh skema fleksibel (katalog produk tiap kategori beda atribut) atau pencarian cepat 1 dokumen berdasarkan ID (seperti buka halaman profil pelanggan saat user login).

---

## TAHAP 6 – Pemrosesan Real-Time (Structured Streaming)

### 1. Inti Cerita
Kita mensimulasikan data transaksi baru yang mengalir masuk sedikit demi sedikit (*Velocity*). Setiap kali ada berkas CSV baru masuk ke folder pantauan `stream_demo/`, Spark otomatis menghitung ulang omzet per jam per kota dan menangkap transaksi anomali bernilai sangat besar.

### 2. Bedah Kode Baris demi Baris (`Cell 34`)

#### A. Persiapan Folder Simulasi & Skema Wajib (`schema_stream`)
- Membuat folder bersih `stream_demo/` lalu menyalin **17 file pertama** (`stream_01.csv` s.d. `stream_17.csv`) dari total 20 file. Sisanya (3 file: `18, 19, 20`) disimpan dulu untuk membuktikan stream bergerak saat file baru masuk.
- Mendefinisikan `schema_stream = StructType([...])`. **Aturan mutlak Structured Streaming:** kita **wajib** memberikan skema eksplisit secara manual (secara default Spark melarang `inferSchema` pada `readStream` supaya tipe kolom konsisten di setiap micro-batch).

#### B. Menentukan Ambang Batas Anomali (`ambang_anomali`)
```python
ambang_anomali = df_parquet.approxQuantile("total_nilai", [0.99], 0.001)[0]
```
- Nilainya ketemu **`Rp 9.450.000,00`** (persentil ke-99 / **P99** dari data historis Parquet).
- **Kenapa pakai P99, bukan P99.9?** (Ini juga masuk di *Troubleshooting Log* Tahap 8!):
  Karena di dataset ini harga barang dan `qty` bersifat diskrit, kombinasi nilai transaksi maksimum (`Rp 10.500.000`) muncul di sekitar `0,48%` baris. Akibatnya, persentil ke-99,9 (`0.999`) jatuh **persis di angka maksimum `10.500.000`**, sehingga syarat `total_nilai > P99.9` menghasilkan **`0` baris**! Dengan menurunkan ambang ke **P99 (`Rp 9.450.000`)**, transaksi ekor atas (~0,74% teratas) berhasil tertangkap dengan akurat.

#### C. Membaca Stream (`readStream`) & `maxFilesPerTrigger = 1`
```python
df_stream_raw = (spark.readStream
                 .schema(schema_stream)
                 .option("header", True)
                 .option("maxFilesPerTrigger", 1)
                 .csv(demo_dir))
```
- **`maxFilesPerTrigger = 1`**: menyuruh Spark mengambil **maksimal 1 file CSV setiap 1 kali detak (*micro-batch*)**, bukan langsung melahap 17 file sekaligus dalam 1 batch. Ini membuat perilaku *streaming* bertahapnya benar-benar nyata dan tidak membuat memori melonjak.
- Diikuti pembersihan ringan yang sama dengan Tahap 3 (buang null, harga `<= 0`, `qty` di luar `1..10`, rapikan `kota`, dan hitung `total_nilai`).

#### D. Dua Query Streaming Berbeda *Output Mode* (`q_agg` vs `q_anomali`)
1. **`q_agg` (Agregasi Window 1 Jam per Kota):**
   ```python
   df_window = df_stream.groupBy(F.window("tanggal", "1 hour"), "kota").agg(...)
   q_agg = df_window.writeStream.outputMode("complete").format("memory").queryName("agregasi_kota").start()
   ```
   - **`F.window("tanggal", "1 hour")`**: mengelompokkan transaksi ke dalam kotak-kotak jam berdasarkan waktu kejadian transaksi (*event-time*, misal `09:00–10:00`, `10:00–11:00`).
   - **`outputMode("complete")`**: dipakai karena ada **agregasi (`groupBy` + `sum`/`count`)**. Setiap kali file baru masuk, angka total pada jam dan kota tertentu bisa bertambah, sehingga seluruh tabel ringkasan di memori (`agregasi_kota`) diperbarui utuh.
2. **`q_anomali` (Deteksi Anomali Real-Time):**
   ```python
   df_anomali = df_stream.filter(F.col("total_nilai") > ambang_anomali)...
   q_anomali = df_anomali.writeStream.outputMode("append").format("memory").queryName("anomali_stream").start()
   ```
   - **`outputMode("append")`**: dipakai karena **hanya memfilter baris tanpa `groupBy`**. Transaksi anomali yang sudah tercatat tidak akan berubah lagi nilainya, jadi cukup tempelkan (*append*) baris anomali baru ke ujung tabel `anomali_stream`.

#### E. Bukti Sebelum vs Sesudah & Penghentian Stream (`processAllAvailable` & `stop`)
- **`q_agg.processAllAvailable()`**: menyuruh notebook menunggu sampai semua file yang tersedia di `stream_demo/` selesai diproses oleh *background thread* Spark, lalu lanjut ke baris kode berikutnya (tidak menggantung selamanya seperti `awaitTermination()`).
- **Bukti Kenaikan Real-Time:**
  - **Kondisi Awal (17 file):** `84.831` transaksi bersih masuk (total omzet `Rp 98,22 miliar`), terdeteksi **`631` anomali**.
  - **Disalin +3 file baru (`stream_18..20` -> total 20 file):** otomatis naik menjadi **`99.798` transaksi** (total omzet `Rp 115,74 miliar`), dan anomali naik menjadi **`744` anomali**!
- **`q_agg.stop()` & `q_anomali.stop()`**: **Wajib dipanggil!** Kalau lupa di-`stop()`, proses pemantau *streaming* akan terus jalan di belakang layar memakan CPU & RAM sehingga Tahap 7 bisa kehabisan memori.

---

## TAHAP 7 – Machine Learning dengan MLlib (2 Model Lengkap)

### 1. Inti Cerita
Kita membangun 2 model menggunakan arsitektur **`Pipeline`** Spark MLlib:
1. **Model 1 — Klasifikasi Pembatalan Pesanan** (*Supervised Learning*: ada label `0` Selesai vs `1` Dibatalkan). Model ini nantinya dipakai lagi di Tahap 8!
2. **Model 3 (Model Kedua di Notebook) — Segmentasi Pelanggan K-Means RFM** (*Unsupervised Learning*: mengelompokkan pelanggan berdasarkan perilaku belanja tanpa kunci jawaban).

---

### 2. Bedah Detail MODEL 1: Klasifikasi Pembatalan (`Cell 37`)

#### A. Persiapan Data, Sampling 20%, & Split 80:20
```python
df_ml = (df_parquet
    .filter(F.col("status_pesanan") != "Dikembalikan")
    .withColumn("label", F.col("flag_batal").cast("double"))
    .sample(False, 0.2, seed=20)
)
train_df, test_df = df_ml.randomSplit([0.8, 0.2], seed=20)
```
- Pesanan `"Dikembalikan"` dikeluarkan karena masalah bisnis kita adalah membedakan pesanan yang **sampai/selesai (`0.0`)** vs **dibatalkan di jalan (`1.0`)**.
- **`.sample(False, 0.2, seed=20)`**: mengambil sampel acak **20%** tanpa pengembalian (`False`) memakai `seed=20` (2 digit akhir NPM `20` biar hasilnya konsisten setiap di-run) supaya pelatihan Random Forest aman dan cepat di RAM 1,5 GB.
- **`randomSplit([0.8, 0.2], seed=20)`**: **80%** untuk belajar (`train_df`), **20%** disimpan untuk ujian (`test_df`).

#### B. Menangani *Class Imbalance* dengan `weightCol`
```python
n_0 = train_df.filter(F.col("label") == 0).count()  # 245,599
n_1 = train_df.filter(F.col("label") == 1).count()  # 62,846
bobot_1 = float(n_0 / n_1)                          # 3.91
train_df = train_df.withColumn("weight", F.when(F.col("label") == 1.0, bobot_1).otherwise(1.0))
```
- **Masalah:** Di data latih ada `245.599` pesanan aman (~80%) vs cuma `62.846` pesanan batal (~20%). Kalau tidak ditangani, model akan "malas" dan menebak semua pesanan = `0` (Aman), karena tebakan malas itu saja sudah dapat *Accuracy* 80%, padahal **0% pesanan batal yang tertangkap**!
- **Solusi:** Kita beri kolom `weight`. Setiap baris yang batal (`label == 1.0`) diberi bobot **`3.91`** (`245599 / 62846`), sedangkan yang aman diberi bobot `1.0`. Jadi kalau model salah menebak 1 pesanan batal, "hukuman/penalti"-nya dihitung setara 3,91 kali kesalahan biasa!

#### C. Rantai `Pipeline` Preprocessing + Algoritma
Kenapa harus dibungkus `Pipeline(stages=[...])`? Supaya urutan pengolahan fitur terkunci rapi menjadi satu kesatuan objek model, mencegah kebocoran data (*data leakage*), dan saat nanti dipakai di data *streaming* Tahap 8 kita tinggal panggil `.transform()` satu baris saja!

Urutan 4 tahap di dalam `Pipeline`:
1. **`StringIndexer` (`metode_pembayaran` -> `metode_idx`, `kota` -> `kota_idx`):** mengubah kata teks menjadi kode angka urut (`0.0, 1.0, 2.0, ...`). Opsi `handleInvalid="keep"` menjaga agar kalau saat prediksi muncul nama kota/metode asing, model tetap jalan tanpa error.
2. **`OneHotEncoder` (`metode_ohe`, `kota_ohe`):** mengubah kode angka tadi menjadi vektor biner `[1, 0, 0, ...]`. Wajib dilakukan supaya model matematika (terutama Logistic Regression) tidak salah paham mengira Kota kode `5` punya derajat 5 kali lebih besar dari Kota kode `1`.
3. **`VectorAssembler` (`features`):** aturan khusus Spark MLlib — semua kolom input (`metode_ohe`, `kota_ohe`, `diskon_persen`, `jarak_km`, `berat_kg`, `lama_kirim_hari`, `qty`) harus disatukan ke dalam **1 kolom vektor tunggal bernama `features`**.
4. **Model Klasifikasi** (3 skenario yang diadu):
   - **Model A:** `LogisticRegression(weightCol="weight", maxIter=20)`
   - **Model B:** `RandomForestClassifier(weightCol="weight", numTrees=30, maxDepth=5, seed=20)` *(patuh aturan soal: maks 50 pohon & kedalaman maks 8!)*
   - **Model C (Eksperimen Peningkatan):** `RandomForest Tuned` -> menaikkan parameter ke batas maksimal (`numTrees=50, maxDepth=8`) + menambah fitur rekayasa baru **`jarak_per_hari`** (`jarak_km / lama_kirim_hari`).

#### D. Cara Baca Tabel Evaluasi & Confusion Matrix Model 1
Hasil pengujian pada `test_df`:
| Model | AUC | Accuracy | F1 |
|---|---|---|---|
| **LogisticRegression (Balanced)** | `0.6116` | `0.6025` | `0.6397` |
| **RandomForest (30 trees, depth 5)** | `0.6071` | `0.5932` | `0.6319` |
| **RandomForest Tuned (50 trees, depth 8 + fitur)** | `0.6103` | `0.5885` | `0.6279` |

- **Arti Metrik:**
  - **AUC (`areaUnderROC`):** ukuran seberapa pintar model memisahkan kelas `1` (batal) dari kelas `0` (aman) di berbagai ambang probabilitas (`0.50` = tebak koin buta; `0.61` = ada sinyal prediktif nyata dari faktor COD, jarak, dan lama kirim).
  - **Accuracy:** total tebakan benar dibagi seluruh data uji (~59–60% karena sekarang model berani menebak kelas `1` akibat `weightCol`).
  - **F1 Score:** rata-rata harmonis *Precision* dan *Recall* (metrik paling seimbang untuk data timpang).
- **Kenapa hasil eksperimen `RF Tuned` AUC-nya naik tipis (`0.6071 -> 0.6103`), tapi Accuracy & F1 turun tipis?**
  Karena dengan `maxDepth=8`, pohon keputusan mulai sedikit terlalu spesifik menghafal noise di data latih (*slight overfitting*), dan fitur `jarak_per_hari` merupakan pembagian langsung dari 2 kolom yang sudah ada di dalam pohon sehingga tambahan informasinya terbatas.
- **Cara Baca Confusion Matrix (`Random Forest`):**
  - `label=0.0, prediction=0.0` -> **`36.866` (True Negative / TN):** Pesanan aman ditebak aman (Benar).
  - `label=1.0, prediction=1.0` -> **`8.643` (True Positive / TP):** Pesanan batal **berhasil ditangkap** sebelum kejadian! (Dari total `15.679` pesanan batal di data uji, lebih dari **55%** berhasil terdeteksi berkat `weightCol`).
  - `label=0.0, prediction=1.0` -> **`24.172` (False Positive / FP):** Pesanan sebenarnya aman tapi ikut dicurigai berisiko batal (*alarm waspada*). Secara bisnis e-commerce, mengirim pesan konfirmasi otomatis WhatsApp ke pesanan yang dicurigai ini biayanya sangat murah dibanding menanggung ongkir hangus kalau pesanan COD benar-benar batal!
  - `label=1.0, prediction=0.0` -> **`7.036` (False Negative / FN):** Pesanan batal yang lolos tidak terdeteksi.

---

### 3. Bedah Detail MODEL 3: Segmentasi Pelanggan K-Means RFM (`Cell 38`)

#### A. Membangun 3 Fitur RFM (`df_rfm`)
Hanya dihitung dari transaksi **`Selesai` (`df_selesai`)** per `pelanggan_id`:
1. **`recency`**: `F.datediff(F.lit("2026-07-01"), F.max(F.to_date("tanggal")))` -> berapa hari jarak dari 1 Juli 2026 ke tanggal terakhir dia belanja. **Hati-hati cara bacanya:** angka `recency` **makin KECIL = makin BAGUS** (artinya baru kemarin belanja!). Kalau angkanya `82` hari berarti sudah hampir 3 bulan menghilang.
2. **`frequency`**: `F.count("*")` -> berapa kali dia belanja sukses.
3. **`monetary`**: `F.sum("total_nilai")` -> berapa total uang yang dia belanjakan.

#### B. Kenapa Wajib Ada `StandardScaler` di K-Means?
```python
assembler_km = VectorAssembler(inputCols=["recency", "frequency", "monetary"], outputCol="rfm_raw")
scaler_km = StandardScaler(inputCol="rfm_raw", outputCol="features", withMean=True, withStd=True)
```
- Algoritma **K-Means** bekerja dengan menghitung **jarak garis lurus (*Euclidean distance*)** antar titik pelanggan.
- Bayangkan `recency` nilainya cuma satuan/puluhan (`1` s.d. `180` hari), sedangkan `monetary` nilainya **puluhan/ratusan juta** (`260.000.000`). Tanpa disamakan skalanya, selisih Rp 1 juta akan dianggap jutaan kali lebih jauh daripada selisih 100 hari!
- **`StandardScaler(withMean=True, withStd=True)`** mengubah ketiga kolom menjadi *Z-score* (rata-rata = `0`, simpangan baku = `1`) sehingga `recency`, `frequency`, dan `monetary` punya bobot suara yang **setara**!

#### C. Cara Baca Tabel Silhouette Score (`k = 2` s.d. `8`)
| Jumlah Klaster (`k`) | Silhouette Score |
|---|---|
| `2` | `0.8846` |
| **`3` (Dipilih)** | **`0.7935`** |
| `4` | `0.7835` |
| `5` | `0.6769` |
| `6` | `0.5852` |
| `7` | `0.5525` |
| `8` | `0.6519` |

- **Cara kerja Silhouette Score (rentang `-1` s.d. `+1`):** membandingkan seberapa rapat jarak pelanggan ke teman satu klasternya dibanding jarak ke klaster tetangga. Skor **di atas `0.70`** artinya struktur pemisahan klaster **sangat kuat dan tegas**.
- **Kenapa pilih `k = 3` (`0.7935`) dan bukan `k = 2` (`0.8846`)?**
  - Karena `k = 2` hanya membelah pelanggan menjadi "VIP vs Sisanya" — pelanggan reguler yang masih rajin belanja tercampur jadi satu dengan pelanggan yang sudah 3 bulan kabur (*churn*).
  - Saat dipecah menjadi **`k = 3`**, skor Silhouette masih sangat tinggi (`0.7935`), belum anjlok seperti di `k = 5..7`, dan menghasilkan **3 kelompok strategi pemasaran yang paling tajam**:
    1. **Klaster `0` (`41.487` pelanggan) — Pelanggan Reguler Aktif:** baru belanja rata-rata **`10,5` hari** lalu, transaksi **`26,3` kali**, nilai **`Rp 29,91 juta`** -> *diberi program poin/upselling*.
    2. **Klaster `1` (`5.604` pelanggan) — Pelanggan Pasif / Berisiko Pergi (*Churn*):** sudah **`82,1` hari** tidak belanja, cuma **`3,8` kali**, nilai **`Rp 4,37 juta`** -> *perlu dikirim voucher "Kangen Belanja" (win-back)*.
    3. **Klaster `2` (`1.882` pelanggan) — Pelanggan VIP / Setia Bernilai Tinggi:** baru belanja **`1,6` hari** lalu, sangat sering (**`223,8` kali**), total belanja fantastis **`Rp 260,02 juta`** -> *diberi layanan prioritas & bebas ongkir khusus*.

#### D. Penyimpanan & Bukti `PipelineModel.load()` di HDFS (`Cell 37` & `Cell 38`)
- Kedua model disimpan ke HDFS:
  - `/tidarmart/models/model_pembatalan`
  - `/tidarmart/models/model_kmeans`
- Keduanya diuji dengan `PipelineModel.load(...)` pada 20 baris sampel uji dan dibandingkan `==` dengan model asli di memori -> keduanya mencetak **`True`** (prediksi 100% identik!).

---

## TAHAP 8 – Integrasi Batch+Stream, Studi Sumber Daya, Spark UI, & Penutup

### 1. Inti Cerita
Puncak dari seluruh proyek! Model klasifikasi pembatalan yang dilatih secara *batch* di Tahap 7 kita ambil dari HDFS dan kita pasang langsung ke aliran *streaming* untuk memberi **skor risiko pembatalan otomatis** begitu pesanan masuk. Setelah itu kita menguji efisiensi partisi Spark (`4` vs `200`) sambil membaca bukti di **Spark UI (`localhost:4040`)**, lalu merangkum solusi bisnis.

### 2. Bedah Kode Baris demi Baris (`Cell 41` & `Cell 43`)

#### A. Integrasi Model ML HDFS ke Structured Streaming (`Cell 41`)
```python
from pyspark.ml.functions import vector_to_array

model_batal_hdfs = PipelineModel.load("hdfs://localhost:9000/tidarmart/models/model_pembatalan")
df_pred_stream = model_batal_hdfs.transform(df_stream_ml)
df_berisiko = (df_pred_stream
    .withColumn("skor_risiko_batal", F.round(vector_to_array("probability")[1], 4))
    .filter(F.col("prediction") == 1.0)
    .select("order_id", "kota", "metode_pembayaran", "jarak_km", "lama_kirim_hari", "skor_risiko_batal")
)
```
- **`PipelineModel.load(...)`**: mengambil model lengkap (sudah termasuk `StringIndexer`, `OneHotEncoder`, `VectorAssembler`, dan `RandomForest`) dari HDFS.
- **`model_batal_hdfs.transform(df_stream_ml)`**: keajaiban Spark! DataFrame *streaming* (`df_stream_ml`) bisa langsung dimasukkan ke `.transform()` persis seperti DataFrame biasa!
- **Apa fungsi `vector_to_array("probability")[1]`? (Sering ditanya dosen!)**
  - Saat Random Forest menebak, ia menghasilkan kolom `probability` bertipe `DenseVector` isi 2 angka: `[peluang_kelas_0_aman, peluang_kelas_1_batal]`, contohnya `[0.3697, 0.6303]`.
  - Karena tipe `Vector` MLlib tidak bisa langsung diambil indeksnya dengan `col("probability")[1]`, kita ubah dulu jadi array biasa memakai **`vector_to_array("probability")`**, lalu ambil indeks **`[1]`** (peluang batal!).
- Difilter `prediction == 1.0` dan dialirkan ke memory sink `pesanan_berisiko_tinggi` (`outputMode("append")`), diproses dengan `processAllAvailable()`, lalu dihentikan rapi dengan `q_risiko.stop()`.
- **Hasil Integrasi:** Dari 20 file stream (`99.798` transaksi bersih), sistem menangkap **`42.824` pesanan berisiko tinggi**, dengan skor risiko tertinggi **`0.6303`** (terlihat di tabel Top 10: didominasi pesanan **COD** dengan lama kirim panjang 4–7 hari di Temanggung & Magelang!).

#### B. Studi Sumber Daya: `shuffle.partitions = 4` vs `200` & Spark UI 4040 (`Cell 41`)
```python
def uji_beban_kerja(partisi):
    spark.conf.set("spark.sql.shuffle.partitions", str(partisi))
    ...
waktu_p4 = uji_beban_kerja(4)
waktu_p200 = uji_beban_kerja(200)
spark.conf.set("spark.sql.shuffle.partitions", "4")
```
- Pekerjaan berat yang diuji: `join` hampir 2 juta baris `df_parquet` dengan `df_produk`, lalu `groupBy("kota", "kategori", "metode_pembayaran")`.
- **Hasil Waktu & Cara Menjelaskannya dengan Bukti Spark UI (Port 4040):**
  - Pada run notebook terakhir, `shuffle.partitions = 4` selesai dalam **`0.51 detik`** dan `shuffle.partitions = 200` selesai dalam **`0.38 detik`** (di catatan eksperimen sebelumnya `0.76 detik` vs `0.48 detik` — pola keduanya konsisten: eksekusi kedua sedikit lebih cepat!).
  - **Pertanyaan Kritis Dosen:** *"Lho, kok `shuffle.partitions = 200` di mesin 2 core malah tidak lemot dan sedikit lebih cepat dari `4`?"*
  - **Jawaban Teknis Berbasis Spark UI 4040 (2 Alasan):**
    1. **Efek *Warm Cache* OS/Spark:** Eksekusi `200` dijalankan tepat setelah eksekusi `4` pada data yang sama, sehingga blok file Parquet sudah hangat di memori penyangga.
    2. **Bukti di Tab *Stages* Spark UI (`localhost:4040`):** Karena kita mengaktifkan **`spark.sql.adaptive.enabled = true` (AQE)** di Tahap 2, Spark melihat bahwa ukuran data hasil *shuffle* agregasi ternyata sangat kecil (hanya **`18,9 KiB` – `46,4 KiB`**). Akibatnya, AQE **otomatis menggabungkan (*coalesce*) 200 partisi tersebut menjadi hanya `1/1` task**! Jadi Spark tidak jadi membuat 200 task kosong yang memboroskan CPU. Selain itu, di Spark UI terlihat tiap micro-batch *streaming* selesai sangat cepat dalam **`88–95 ms`**.
  - Di baris akhir fungsi uji, kita kembalikan ke `spark.conf.set("spark.sql.shuffle.partitions", "4")` sebagai praktik terbaik pada VM terbatas (karena di *streaming*, AQE otomatis mati sebagaimana terlihat di log `WARN: spark.sql.adaptive.enabled is not supported in streaming`, sehingga angka `4` benar-benar menyelamatkan performa *streaming*!).

#### C. Penutup: Troubleshooting, Rekomendasi Bisnis, Skalabilitas 1.000x, & `spark.stop()` (`Cell 42` & `Cell 43`)
1. **3 Masalah Nyata (*Troubleshooting Log*) yang Pernah Kita Alami & Solusinya:**
   - **`ImportError: pyarrow requires NumPy 2.0`:** Saat mencoba baca HDFS pakai `pyarrow`, bentrok dengan NumPy `1.26.4` bawaan VM. Karena dilarang install/upgrade library sembarangan, solusinya murni memakai `spark.read` langsung ke `hdfs://localhost:9000/...`.
   - **Warning `No Partition Defined` & hasil B vs E sempat `False`:** Terjadi karena `Window.orderBy` tanpa partisi dan beda filter `df_parquet` vs `df_selesai`. Solusinya tambah `partitionBy(F.lit(1))` dan samakan `df_selesai` sampai perbandingan menjadi `True`.
   - **Anomali Streaming `0` saat pakai P99.9:** Karena nilai maksimum diskrit (`Rp 10,5 juta`) muncul di ~0,48% transaksi sehingga `P99.9 == nilai maksimum`. Solusinya turunkan ke **P99 (`Rp 9,45 juta`)**.
2. **3 Rekomendasi Bisnis Berbasis Angka (Khusus VARIAN 0):**
   - **Perketat / verifikasi otomatis pesanan COD:** Karena COD punya tingkat batal ~10 poin persen lebih tinggi (tembus `31,47%` pada kirim 5 hari & terdeteksi mendominasi skor risiko ML `0,63`), terapkan konfirmasi chat otomatis sebelum barang dikirim dan promo diskon ongkir khusus pembayaran non-tunai (E-Wallet/Transfer).
   - **Prioritaskan perbaikan kurir di 3 kota paling merugi:** **Kebumen (`Rp 66,68 M` hilang; COD batal `29,42%`)**, **Yogyakarta (`Rp 65,02 M`)**, dan **Solo (`Rp 64,08 M`)**.
   - **Bangun gudang transit (*hub*) untuk pengiriman jarak `>= 80 km`:** Karena grafik Tahap 4G membuktikan tingkat batal menembus **`> 20%`** mulai jarak **`80–109 km`** hingga `22,46%` (`>= 140 km`). Gudang transit memangkas jarak & hari kirim.
3. **Jika Data Membesar 1.000x Lipat (~200 GB / ~2 Miliar Baris) di Dunia Nyata:**
   - **Penyimpanan:** HDFS multi-node dengan **replikasi = 3** (tahan gagal disk/server).
   - **Komputasi:** Spark klaster terdistribusi di atas **YARN / Kubernetes** (bukan `local[2]`), banyak *executor*, `shuffle.partitions` dinaikkan (200–1.000+).
   - **Streaming:** Sumber file CSV diganti message broker sesungguhnya seperti **Apache Kafka**.
   - **NoSQL:** MongoDB dijalankan dalam mode **Sharded Cluster** + **Replica Set**.
4. **Sel Terakhir (`Cell 43`):** `spark.stop()` -> mematikan `SparkSession` dan melepaskan seluruh RAM kembali ke sistem operasi dengan bersih.

---

## Lembar Contekan Kilat 30 Detik (Baca Tepat Sebelum Maju Presentasi!)

| Bagian | Angka Kunci & Kata Kunci Wajib Ingat |
|---|---|
| **Identitas** | NPM `2505060020`, `SEED 60020`, **Varian 0** (Pembatalan & Logistik) |
| **Tahap 1 (HDFS)** | Raw CSV `187,2 MB`, Pelanggan `6,0 MB`, Produk `681,6 KB`, 20 file stream. `fsck HEALTHY`, replikasi `1` |
| **Tahap 2 (Profiling)** | `local[2]`, RAM `1536m`, partisi `4`, AQE `true`. `2.010.000` baris -> `10.000` duplikat, null ~`0,3%`, `1.994` harga negatif, `1.040` outlier `qty=999`, `24` variasi kota, `29,54%` produk punya `tags` |
| **Tahap 3 (ETL Parquet)** | Bersih jadi **`1.984.973`** baris (`0` error, `8` kota). Ukuran turun **71%** (`187,2 MB` -> **`54,5 MB`**), `partitionBy("bulan")` |
| **Tahap 4 (Analitik)** | `F.broadcast()` hemat shuffle. `lag` (tren bulanan), `dense_rank` (Top 5/kota), `rowsBetween` (kumulatif & MA-7). **Varian 0:** COD 5 hari batal **`31,47%`**, Kebumen-COD **`29,42%`**, jarak **`>= 80 km`** tembus `>20%`, rugi terbesar **Kebumen `Rp 66,68 M`**, Yogya `Rp 65,02 M`, Solo `Rp 64,08 M` |
| **Tahap 5 (MongoDB)** | `50.000` pelanggan, `5.000` produk (*schemaless*), `49.345` `profil_pelanggan` (`toLocalIterator` + batch `5.000`). Index `pelanggan_id`: `COLLSCAN` (~`15 ms`) -> **`IXSCAN` (`4 ms`)** |
| **Tahap 6 (Streaming)** | `schema_stream` eksplisit, `maxFilesPerTrigger=1`, ambang **P99 `Rp 9,45 juta`**. `complete` (agregasi 1 jam) vs `append` (anomali). 17 file -> 20 file: **`84.831 -> 99.798`** trx, **`631 -> 744`** anomali. `stop()` |
| **Tahap 7 (MLlib)** | **Model 1:** `weightCol = 3,91` (atasi imbalance), Pipeline (`StringIndexer` -> `OHE` -> `VectorAssembler` -> `LR`/`RF`), AUC ~`0,61`. **Model 3 K-Means:** RFM + wajib `StandardScaler`, pilih **`k=3`** (Silhouette **`0,7935`**): Reguler `41.487`, Pasif `5.604`, VIP `1.882`. Simpan & `load()` HDFS = `True` |
| **Tahap 8 (Integrasi)** | Load model HDFS ke stream + `vector_to_array("probability")[1]` -> **`42.824`** pesanan berisiko (skor maks `0,6303`). Partisi `4` vs `200`: AQE di Spark UI 4040 meringkas `200` partisi jadi **`1/1` task** (`18,9–46,4 KiB`), micro-batch **`88–95 ms`** |
