# Roadmap — Penanda Akun API & Multi-Account Persistence

> **Status: Rencana mendatang (BELUM dieksekusi).**  
> Dokumen ini mencatat langkah persiapan arsitektur agar migrasi dari mode *single-account* ke *multiple persistent logins* (multi-akun) berjalan mulus tanpa merusak kompatibilitas API.

## Latar Belakang
Saat ini `wa-29dec26` melayani **1 akun WhatsApp** dengan 1 `API_KEY` global (HTTP Basic Auth). Ketika nanti ditambah dukungan **multi-akun persisten**, setiap request API dan payload webhook harus secara eksplisit menandai akun WhatsApp mana yang dimaksud / sedang login.

## Desain Penanda Akun (Rencana)
Gunakan salah satu (atau kombinasi) mekanisme identifikasi berikut:
1. **Master Key + Account Token (disarankan)**
   - `MASTER_API_KEY`: hanya untuk mengelola daftar akun (`POST /accounts`, `GET /accounts`, `DELETE /accounts/:id`).
   - `account_token` (API key unik per akun, mis. `wa_acc_<random>`): dikirim di header `Authorization: Bearer <account_token>` atau Basic Auth password untuk operasi pesan (`/send`, `/delete/*`, `/groups`, `/status`, `/webhook`).
2. **Alternatif Header / Field Eksplisit**
   - Header `X-Account-ID: <account_id>` atau field JSON `"account_id": "<account_id>"` saat memakai master key.
   - Setiap respons API dan payload webhook wajib menyertakan:
     ```json
     {
       "account_id": "acc_01",
       "account_jid": "628123456789@s.whatsapp.net"
     }
     ```

## Langkah Implementasi (Urutan Eksekusi Nanti)

### Tahap 1 — Abstraksi Store & Registry Akun
1. Ubah `Gateway` (single `*whatsmeow.Client`) menjadi `Manager` berisi `map[string]*Session` yang dilindungi `sync.RWMutex`.
2. Simpan metadata akun di SQLite (mis. tabel `accounts`: `account_id`, `token_hash`, `jid`, `device_name`, `device_platform`, `webhook_url`, `webhook_internal`, `created_at`).
3. Tetap gunakan **1 SQLite container** (`sqlstore.New` di `/data/session.db`) dengan `container.GetDevice(jid)` / `container.NewDevice()` agar tetap hemat RAM dan tidak membuka banyak file DB.

### Tahap 2 — Middleware Auth & Routing Berbasis Akun
1. Perbarui `authMiddleware` agar mengenali:
   - `account_token` (resolve otomatis ke `Session` terkait tanpa perlu `account_id` di body).
   - `MASTER_API_KEY` + header `X-Account-ID` / query `?account_id=` untuk admin/dashboard.
2. Pastikan kompatibilitas mundur: jika `account_id` tidak dikirim dan hanya ada 1 akun aktif (legacy `API_KEY`), arahkan ke akun default tersebut.

### Tahap 3 — Webhook & Respons API
1. Tambahkan `account_id` dan `account_jid` ke:
   - `WebhookPayload` (eksternal & internal buffer).
   - Respons `/status`, `/send`, `/delete/everyone`, `/delete/me`, `/groups`, `/pair`, `/logout`.
2. Isolasi buffer webhook internal per akun (atau batasi total global untuk menjaga RAM di Railway).

### Tahap 4 — Lifecycle & Persistence Multi-Akun
1. Saat server start, muat semua akun yang memiliki JID tersimpan dari `container.GetAllDevices()`, sambungkan otomatis secara bertahap (jitter kecil agar tidak burst).
2. Reconnect, watchdog, dan `PermanentDisconnect` berjalan per `Session` (satu akun terputus tidak mengganggu akun lain).
3. Batasi jumlah maksimum akun (mis. `MAX_ACCOUNTS`, default konservatif) sesuai kapasitas RAM Railway.

### Tahap 5 — Web UI & Dokumentasi
1. Tambahkan switcher / daftar akun di `/` (tambah akun baru, pairing QR/kode per akun, status per akun, logout/hapus per akun).
2. Perbarui `/doc` dengan contoh header `Authorization: Bearer <account_token>` dan `X-Account-ID`.
3. Uji regresi end-to-end: isolasi sesi, isolasi webhook, kirim/reply/hapus lintas akun, dan persistence setelah restart/redeploy.
