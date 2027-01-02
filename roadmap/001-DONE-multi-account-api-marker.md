# 001 — Penanda Akun API & Multi-Account Persistence

- **Status:** `DONE` (selesai dieksekusi)
- **Tanggal selesai:** 2027-01-02
- **File terkait:** `main.go`, `README.md`

## Yang Telah Diimplementasikan
1. **Account Registry (`meta.db`) + Migrasi Otomatis**
   - Tabel `accounts` menyimpan `id`, `label`, `token_hash` (SHA-256), `jid`, `device_name`, `device_platform`, `webhook_url`, `webhook_internal`, `group_mode`, dan `allowed_groups`.
   - Saat start pertama kali dari deploy single-account lama, otomatis membuat akun `default` yang menautkan sesi lama di `session.db` dan memigrasi `webhook.txt`, `webhook_internal.txt`, serta `group_filter.json`.
2. **Satu SQLite Container untuk Multi-Akun**
   - `Manager` mengelola banyak `AccountSession` dengan `container.GetDevice(jid)` / `container.NewDevice()`.
   - Reconnect, watchdog, QR/pairing flow, `PermanentDisconnect`, webhook internal, dan filter grup terisolasi per akun.
   - Worker pool webhook eksternal tetap *shared* & *lazy* agar hemat RAM.
3. **Penanda Akun API & Auth Tanpa Popup Browser**
   - `MASTER_API_KEY` (fallback otomatis ke `API_KEY` lama) + header `X-Account-ID` / `?account_id=`.
   - `account_token` unik per akun (`Authorization: Bearer <token>`), terkunci ke akun terkait.
   - Semua respons API dan payload webhook menyertakan `account_id` dan `account_jid`.
   - Web UI (`/`) memakai **form login di dalam halaman** (hanya password/key, tanpa username, tanpa popup `WWW-Authenticate`).
4. **Riwayat Teks 7×24 Jam Terisolasi per Akun**
   - `messages.db` memiliki kolom `account_id` (auto-migrasi dari DB lama).
5. **Manajemen Akun di API & Web UI**
   - `GET/POST/DELETE /accounts`, `POST /accounts/token`, batas `MAX_ACCOUNTS` (default `5`).
   - Account switcher, form `+ Akun`, dan tombol `Keluar` di header Web UI.
