# wa-29dec26

WA gateway ringan (*seamless slim*) berbasis Go + `whatsmeow` dengan dukungan **multi-akun persisten**:
- **Login Web UI di dalam halaman** — cukup masukkan **`API_KEY`** / **`MASTER_API_KEY`** atau **`account_token`** (tanpa username & tanpa popup alert browser)
- **Multi-akun persisten** — satu SQLite container (`session.db`) + registry akun (`meta.db`), otomatis memigrasi deploy single-account lama ke akun `default`
- **Penanda akun API** — setiap respons API & webhook menyertakan `account_id` dan `account_jid`
- **Tautkan perangkat** via **QR Code** atau **Pairing Code nomor HP** (`08...` maupun `628...`)
- **Nama & icon perangkat kustom** lewat env `DEVICE_NAME` dan `DEVICE_PLATFORM`
- **Riwayat teks 7×24 jam** di SQLite terpisah (`messages.db`, terisolasi per akun, auto-hapus tiap 1 jam) sehingga **reply** dan **hapus pesan** cukup mengirim ID pesan
- **Filter grup yang didengar** (`all`, `allowlist`, `none`) per akun untuk mengabaikan grup trafik tinggi **sebelum** teks/riwayat/webhook diproses
- **Teks saja** — kirim pesan personal/grup, **reply (quote)**, **hapus untuk semua orang (revoke)**, dan **hapus untuk saya**
- **Webhook eksternal & internal** — worker eksternal *shared & lazy*, serta **Webhook Internal (Default)** per akun dengan switch **ON/OFF** dan buffer RAM maks 50 pesan

## Deploy ke Railway (CI/CD Otomatis)

1. Buka [Railway](https://railway.app) → **New Project** → **Deploy from GitHub repo** → pilih `diarmacpro/wa-29dec26`.
2. **Wajib** tambahkan **Volume**:
   - **Mount Path:** `/data`
   - Menyimpan `/data/session.db`, `/data/meta.db`, dan `/data/messages.db`.
3. **Wajib** tambahkan Environment Variable:
   - `API_KEY` — kunci akses master (username tidak diperlukan). Server menolak start bila `API_KEY` maupun `MASTER_API_KEY` kosong.
4. *(Opsional)* Environment Variable tambahan:
   - `MASTER_API_KEY` — bila diisi, menimpa `API_KEY` sebagai master key.
   - `MAX_ACCOUNTS` — batas maksimum akun WA (default: `5`).
   - `ALLOWED_GROUPS` — filter grup awal untuk akun `default`: `all`, `none`, atau daftar JID dipisah koma.
   - `HISTORY_TTL_HOURS` — lama simpan riwayat teks di `messages.db` dalam jam (default: `168` = 7×24 jam; `0` = nonaktif).
   - `WEBHOOK_URL` — URL webhook eksternal awal untuk akun `default`.
   - `WEBHOOK_INTERNAL` — `true`/`false` webhook internal awal untuk akun `default`.
   - `DEVICE_NAME` — nama perangkat default di *Perangkat Tertaut* (default: `Chrome (Linux)`).
   - `DEVICE_PLATFORM` — icon platform: `CHROME`, `DESKTOP`, `FIREFOX`, `SAFARI`, `EDGE`, `OPERA`, `IPAD`, atau `ANDROID_TABLET`.
5. Buka **Settings → Networking → Generate Domain**, lalu buka domain tersebut dan masukkan `API_KEY` di halaman login.

> **Catatan Deploy Railway vs Lokal:** Variabel di Railway diatur lewat tab **Variables** di dashboard Railway — bagian *Menjalankan Lokal* di bawah hanya untuk pengujian di komputer lokal dan **tidak memengaruhi** deployment Railway.

File `railway.json` sudah mengatur `overlapSeconds: 0` (mencegah bentrok sesi & korupsi SQLite) dan `drainingSeconds: 15`.

## Endpoint API

Autentikasi menerima salah satu dari:
- Cookie sesi Web UI (dari `POST /auth/login` — **tanpa popup browser**)
- Header `Authorization: Bearer <token>` (**disarankan untuk API**)
- HTTP Basic Auth password (kompatibilitas lama)

Gunakan `X-Account-ID: <id>` (atau `?account_id=<id>`) saat memakai master key; `account_token` otomatis terkunci ke akunnya. Semua `POST` wajib header `Content-Type: application/json`.

| Method | Path | Deskripsi |
| :--- | :--- | :--- |
| `POST` | `/auth/login` | Login Web UI: `{"key": "..."}` (tanpa username) |
| `POST` | `/auth/logout` | Keluar dari sesi Web UI |
| `GET` | `/accounts` | Daftar akun terdaftar |
| `POST` | `/accounts` | Tambah akun baru (master only): `{"id": "cs_toko", "label": "CS Toko"}` |
| `POST` | `/accounts/token` | Buat / rotasi `account_token` (master only) |
| `DELETE` | `/accounts?account_id=...` | Hapus akun non-default (master only) |
| `GET` | `/` | Web UI (login in-page, switcher akun, pairing, webhook, filter grup, kirim/reply, hapus) |
| `GET` | `/doc` | Dokumentasi lengkap pengguna & API |
| `GET` | `/status` | Status koneksi, `account_id`, `account_jid`, QR, pairing, webhook, riwayat, filter grup |
| `POST` | `/pair` | Minta pairing code: `{"phone": "08123456789"}` |
| `POST` | `/webhook` | Set / nonaktifkan webhook eksternal akun aktif |
| `GET/DELETE` | `/webhook/internal` | Baca / bersihkan buffer webhook internal akun aktif |
| `POST` | `/webhook/internal/toggle` | Switch ON/OFF webhook internal: `{"enabled": true}` |
| `GET/POST` | `/settings/groups` | Baca / atur filter grup (`all` / `allowlist` / `none`) |
| `GET` | `/groups` | Daftar grup WA akun aktif |
| `GET` | `/messages` | Riwayat teks 7×24 jam akun aktif (`?chat=...&limit=50`) |
| `POST` | `/send` | Kirim teks; opsional `reply_to` (reply otomatis jika ditemukan di riwayat 7×24 jam; bila tidak ditemukan dikirim sebagai pesan biasa dengan `"replied": false`) |
| `POST` | `/delete/everyone` | Hapus untuk semua orang (revoke); cukup `message_id` bila di riwayat |
| `POST` | `/delete/me` | Hapus untuk saya (app state sync); cukup `message_id` bila di riwayat |
| `POST` | `/logout` | Logout sesi WhatsApp akun aktif |

## Webhook & Pengambilan Data

Setiap akun punya pengaturan webhook sendiri: satu buffer internal dan satu URL eksternal per akun. Pesan antar akun tidak tercampur. Yang dipakai bersama hanya antrean dan worker pengirim webhook eksternal.

**Data**
- Webhook internal: maks. 50 pesan terbaru per akun, terbaru di urutan pertama
- Webhook eksternal: dikirim via POST ke URL Anda
- Riwayat (/messages): maks. 200 per permintaan

**Penyimpanan**
- Internal: RAM, hilang saat restart/redeploy atau saat dimatikan
- Eksternal: tidak disimpan gateway; 3x percobaan lalu dibuang
- Riwayat: SQLite, default 168 jam

### Ambil pesan dari webhook internal

```bash
curl -H "Authorization: Bearer <account_token>" https://DOMAIN/webhook/internal

# dengan master key, sebutkan akunnya
curl -H "Authorization: Bearer <API_KEY>" -H "X-Account-ID: cs_toko" https://DOMAIN/webhook/internal
```

Respons: `account_id`, `account_jid`, `enabled`, `count`, `limit`, `items[]`.

### Bentuk data (item internal = body POST eksternal)

```json
{
  "account_id": "cs_toko",
  "account_jid": "628111@s.whatsapp.net",
  "id": "3EB0XXXX",
  "from": "628222@s.whatsapp.net",
  "chat": "628222@s.whatsapp.net",
  "sender_name": "Budi",
  "is_group": false,
  "text": "Halo",
  "timestamp": "2027-01-02T07:00:00Z"
}
```

### Kontrol dan riwayat

```bash
# aktifkan webhook internal
curl -X POST https://DOMAIN/webhook/internal/toggle -H "Authorization: Bearer <account_token>" -H "Content-Type: application/json" -d '{"enabled":true}'
# kosongkan buffer
curl -X DELETE -H "Authorization: Bearer <account_token>" https://DOMAIN/webhook/internal
# set webhook eksternal ("" untuk mematikan)
curl -X POST https://DOMAIN/webhook -H "Authorization: Bearer <account_token>" -H "Content-Type: application/json" -d '{"url":"https://server-anda/wa"}'
# riwayat tersimpan
curl -H "Authorization: Bearer <account_token>" "https://DOMAIN/messages?chat=628123456789&limit=100"
```

### Catatan

- Webhook hanya memuat pesan teks masuk. Grup mengikuti filter grup akun.
- GET /webhook/internal tidak menghapus data. Gunakan id untuk menghindari proses ganda.
- Polling harus lebih cepat daripada masuknya 50 pesan; jika tidak, pesan lama tertimpa.
- Endpoint eksternal sebaiknya membalas 2xx segera (batas 10 detik) lalu memproses di belakang layar. Request tidak ditandatangani, jadi pakai URL HTTPS yang sulit ditebak.
- Tanpa X-Account-ID, master key memakai akun default.

## Roadmap

Seluruh rencana perubahan disimpan rapi di folder [`roadmap/`](roadmap/):
- [`roadmap/001-DONE-multi-account-api-marker.md`](roadmap/001-DONE-multi-account-api-marker.md) — **DONE** (multi-akun persisten, penanda akun API, & login tanpa username/popup)

## Menjalankan Lokal (Opsional, Khusus Dev Komputer Sendiri)

Tidak memengaruhi deploy Railway (Railway tetap memakai `Dockerfile` + tab **Variables**):

```bash
go mod tidy
API_KEY=rahasia DB_PATH=./session.db PORT=8080 go run .
```

## Batas yang Perlu Diketahui

- `whatsmeow` bukan library resmi WhatsApp; hindari pengiriman massal/spam untuk meminimalkan risiko pembatasan nomor.
- WhatsApp mengeluarkan perangkat tertaut bila HP utama tidak dipakai >14 hari atau perangkat tertaut tidak aktif >30 hari.
- Perbarui versi `whatsmeow` secara berkala agar tidak terkena `ClientOutdated`.

## Kunci per Akun

- `API_KEY` mengelola daftar akun. Isi akun (pesan, grup, webhook, logout, token) butuh password akun lewat `POST /auth/bind`, atau `account_token`.
- Password dipasang saat akun pertama kali dibuka. Pasang segera setelah deploy.
- Skrip lama yang memakai master key akan mendapat `403 account_locked`. Ganti ke `account_token`, atau set `MASTER_FULL_ACCESS=true`.
- Lupa password: set `RESET_PASSWORD=<id_akun>`, deploy, lalu hapus variabel itu.
