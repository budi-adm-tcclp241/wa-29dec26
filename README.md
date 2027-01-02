# wa-29dec26

WA gateway ringan (*seamless slim*) satu akun berbasis Go + `whatsmeow`:
- **Web UI simpel** + dokumentasi bawaan di **`/doc`**, dengan proteksi **Basic Auth (`API_KEY`)**
- **Tautkan perangkat** via **QR Code** atau **Pairing Code nomor HP** (mendukung format `08...` maupun `628...`)
- **Nama & icon perangkat kustom** lewat env `DEVICE_NAME` dan `DEVICE_PLATFORM`
- **Sesi awet** disimpan di SQLite (`/data/session.db`) terpisah dari riwayat pesan
- **Riwayat teks 7×24 jam** di SQLite terpisah (`/data/messages.db`, default `HISTORY_TTL_HOURS=168`, auto-hapus tiap 1 jam) sehingga **reply** dan **hapus pesan** cukup mengirim ID pesan saja tanpa perlu repot mengisi pengirim/cuplikan teks
- **Filter grup yang didengar** (`all`, `allowlist`, `none`) untuk mengabaikan grup trafik tinggi **sebelum** teks/riwayat/webhook diproses (hemat CPU, RAM, & DB)
- **Auto-reconnect & watchdog** + deteksi putus permanen agar status selalu akurat
- **Teks saja** — kirim pesan personal/grup, **reply (quote)**, **hapus untuk semua orang (revoke)**, dan **hapus untuk saya**
- **Webhook eksternal & internal** — worker eksternal *lazy* (aktif hanya saat URL diisi), serta **Webhook Internal (Default)** dengan switch **ON/OFF** dan buffer RAM maks 50 pesan (default **OFF** untuk hemat RAM)

## Deploy ke Railway (CI/CD Otomatis)

1. Buka [Railway](https://railway.app) → **New Project** → **Deploy from GitHub repo** → pilih `diarmacpro/wa-29dec26`.
2. **Wajib** tambahkan **Volume** di service tersebut:
   - **Mount Path:** `/data`
   - Menyimpan `/data/session.db`, `/data/messages.db`, `/data/webhook.txt`, `/data/webhook_internal.txt`, dan `/data/group_filter.json`.
3. **Wajib** tambahkan Environment Variable:
   - `API_KEY` — kunci akses untuk Basic Auth semua endpoint & Web UI (username bebas, password = `API_KEY`). Server menolak start bila kosong.
4. *(Opsional)* Environment Variable tambahan:
   - `ALLOWED_GROUPS` — filter grup awal: `all`, `none`, atau daftar JID grup dipisah koma (mis. `1203630...@g.us,1203631...@g.us`). Bila diisi, menimpa pengaturan Web UI tiap restart.
   - `HISTORY_TTL_HOURS` — lama simpan riwayat teks di `messages.db` dalam jam (default: `168` = 7×24 jam; isi `0` untuk menonaktifkan).
   - `WEBHOOK_URL` — URL tujuan untuk menerima pesan teks masuk. **Catatan:** bila env ini diisi, nilainya menimpa URL yang disimpan lewat Web UI setiap kali server restart.
   - `WEBHOOK_INTERNAL` — `true`/`false` untuk status awal webhook internal (default `false`; bila diisi, menimpa posisi switch Web UI tiap restart).
   - `DEVICE_NAME` — nama perangkat yang tampil di *Perangkat Tertaut* WhatsApp (default: `Chrome (Linux)`).
   - `DEVICE_PLATFORM` — icon platform bawaan WhatsApp: `CHROME` (default), `DESKTOP`, `FIREFOX`, `SAFARI`, `EDGE`, `OPERA`, `IPAD`, atau `ANDROID_TABLET`.
   - Perubahan `DEVICE_NAME`/`DEVICE_PLATFORM` hanya berlaku untuk **pairing baru** (logout lalu tautkan ulang sekali).
5. Buka **Settings → Networking → Generate Domain**, lalu buka domain tersebut untuk scan QR atau masukkan nomor HP.

File `railway.json` sudah mengatur `overlapSeconds: 0` (mencegah bentrok sesi & korupsi SQLite) dan `drainingSeconds: 15` (memberi waktu shutdown aman).

## Endpoint API

Semua route menggunakan **HTTP Basic Auth** (username bebas, password = `API_KEY`). Semua `POST` wajib mengirim header `Content-Type: application/json`.

| Method | Path | Deskripsi |
| :--- | :--- | :--- |
| `GET` | `/` | Web UI (status, QR / pairing code, webhook eksternal & internal, filter grup, kirim/reply pesan, hapus pesan, daftar grup) |
| `GET` | `/doc` | Dokumentasi lengkap pengguna, API, dan ringkasan roadmap |
| `GET` | `/status` | Status koneksi, JID akun, QR base64, pairing code, status webhook, `history_ttl_hours`, dan `group_listen_mode` |
| `POST` | `/pair` | Minta pairing code: `{"phone": "08123456789"}` atau `628123456789` |
| `POST` | `/webhook` | Set / nonaktifkan webhook eksternal: `{"url": "https://example.com/hook"}` atau `{"url": ""}` |
| `GET` | `/webhook/internal` | Ambil status & isi buffer webhook internal (maks 50 pesan teks terbaru di RAM) |
| `DELETE` | `/webhook/internal` | Kosongkan buffer webhook internal |
| `POST` | `/webhook/internal/toggle` | Switch ON/OFF webhook internal: `{"enabled": true}` atau `{"enabled": false}` |
| `GET` | `/settings/groups` | Baca mode & allowlist grup yang didengar |
| `POST` | `/settings/groups` | Atur filter grup: `{"mode": "allowlist", "groups": ["1203630...@g.us"]}` (`all` / `allowlist` / `none`) |
| `GET` | `/groups` | Daftar grup WA yang diikuti (untuk mengambil JID `@g.us`) |
| `GET` | `/messages` | Riwayat pesan teks 7×24 jam dari `messages.db` (query opsional: `chat`, `limit` maks 200) |
| `POST` | `/send` | Kirim pesan teks. Untuk reply cukup kirim `reply_to` + `text` (field `to`, `reply_sender`, `reply_text` otomatis diisi dari riwayat 7×24 jam bila tersedia) |
| `POST` | `/delete/everyone` | Hapus pesan untuk semua orang (revoke). Cukup `message_id` bila masih ada di riwayat 7×24 jam |
| `POST` | `/delete/me` | Hapus pesan untuk saya sendiri (app state sync). Cukup `message_id` bila masih ada di riwayat 7×24 jam |
| `POST` | `/logout` | Putuskan & reset sesi untuk login ulang |

## Rencana Mendatang (`ROADMAP.md`)

> **Status: belum dieksekusi.** Detail lengkap langkah migrasi ada di [`ROADMAP.md`](ROADMAP.md).

- Penanda akun API (`MASTER_API_KEY` + `account_token` per akun / header `X-Account-ID`) serta field `account_id` dan `account_jid` di setiap respons API dan payload webhook.
- Migrasi arsitektur ke **multiple persistent logins** (multi-akun) memakai satu SQLite container (`container.GetAllDevices()`) dengan isolasi sesi, reconnect, watchdog, dan buffer webhook per akun.

## Menjalankan Lokal

```bash
go mod tidy
API_KEY=rahasia DB_PATH=./session.db PORT=8080 go run .
```

## Batas yang Perlu Diketahui

- `whatsmeow` bukan library resmi WhatsApp; hindari pengiriman massal/spam untuk meminimalkan risiko pembatasan nomor.
- WhatsApp mengeluarkan perangkat tertaut bila HP utama tidak dipakai >14 hari atau perangkat tertaut tidak aktif >30 hari.
- Perbarui versi `whatsmeow` secara berkala agar tidak terkena `ClientOutdated`.
