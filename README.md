# DistriShop — Aplikasi Web Berbasis Database Terdistribusi (3-Shard DDBMS)

Proyek akhir Sistem Basis Data Terdistribusi: implementasi **3 shard PostgreSQL** menggunakan Docker Compose, **hash sharding (MD5)**, **co-location**, **replikasi penuh tabel referensi** dengan *failover*, **query single-shard & scatter-gather**, **agregasi Map-Reduce lintas shard**, serta **transaksi lintas shard menggunakan Two-Phase Commit (2PC)**.

## Prasyarat
- Docker Desktop / Docker Compose
- Node.js v18 atau lebih baru

## Cara Menjalankan
1. Ekstrak folder `distrishop-ddbms` lalu masuk ke direktori proyek:
   ```bash
   cd distrishop-ddbms
   npm install
   ```
2. Jalankan 3 node PostgreSQL:
   ```bash
   docker compose up -d
   docker compose ps
   ```
3. Jalankan server koordinator (Terminal 1):
   - **Windows PowerShell:**
     ```powershell
     $env:SHARD_COUNT=3; node server.js
     ```
   - **Linux / macOS / Git Bash:**
     ```bash
     SHARD_COUNT=3 node server.js
     ```
4. Isi data awal 100 pelanggan & 5 produk (Terminal 2):
   ```bash
   node seed.js
   ```
5. Buka dashboard di browser: `http://localhost:3000`

## Daftar Endpoint Utama
- `GET /customers/:id` — Query single-shard + local JOIN (`customers` & `accounts`)
- `GET /customers` — Query scatter-gather lintas seluruh shard
- `GET /total-balance` — Agregasi Map-Reduce lintas shard
- `GET /stats` — Distribusi jumlah data per shard
- `GET /products` — Replicated read dengan random load-balancing & failover otomatis (AP)
- `POST /products` — Replicated write atomik ke seluruh shard via 2PC (CP)
- `POST /orders` — Pemesanan single-shard (local JOIN `products` + potong saldo)
- `POST /transfer` — Transfer saldo (lokal ACID jika sama shard, 2PC jika lintas shard)
- `GET /admin/prepared` — Inspeksi transaksi `pg_prepared_xacts` (in-doubt)
- `POST /admin/recover` — Pemulihan seragam (`COMMIT` / `ROLLBACK`) transaksi in-doubt

## Benchmark dengan Autocannon (1, 2, dan 3 Shard)
Untuk setiap nilai `N` (`1`, `2`, `3`):
```bash
docker compose down -v && docker compose up -d
# Jalankan server dengan SHARD_COUNT=N, lalu:
node seed.js
npx autocannon -c 20 -d 15 http://localhost:3000/customers/7
npx autocannon -c 20 -d 15 http://localhost:3000/customers
npx autocannon -c 20 -d 15 http://localhost:3000/products
```
