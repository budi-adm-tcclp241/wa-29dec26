# wa-29dec26

WA gateway ringan (*seamless slim*) satu akun berbasis Go + `whatsmeow`:
- **Web UI simpel** dengan proteksi **Basic Auth (`API_KEY`)**
- **Tautkan perangkat** via **QR Code** atau **Pairing Code nomor HP** (mendukung format `08...` maupun `628...`)
- **Nama & icon perangkat kustom** lewat env `DEVICE_NAME` dan `DEVICE_PLATFORM`
- **Sesi awet** disimpan di SQLite (khusus kredensial & kunci sesi, **tanpa menyimpan riwayat pesan**)
- **Auto-reconnect & watchdog** + deteksi putus permanen agar status selalu akurat
- **Teks saja** — kirim pesan ke personal maupun grup, dan teruskan pesan teks masuk (chat pribadi & grup; status WA/newsletter diabaikan) ke Webhook dengan retry

## Deploy ke Railway (CI/CD Otomatis)

1. Buka [Railway](https://railway.app) → **New Project** → **Deploy from GitHub repo** → pilih `diarmacpro/wa-29dec26`.
2. **Wajib** tambahkan **Volume** di service tersebut:
   - **Mount Path:** `/data`
   - Agar sesi login tersimpan di `/data/session.db` dan tidak hilang saat redeploy.
3. **Wajib** tambahkan Environment Variable:
   - `API_KEY` — kunci akses untuk Basic Auth semua endpoint & Web UI (username bebas, password = `API_KEY`). Server menolak start bila kosong.
4. *(Opsional)* Environment Variable tambahan:
   - `WEBHOOK_URL` — URL tujuan untuk menerima pesan teks masuk. **Catatan:** bila env ini diisi, nilainya menimpa URL yang disimpan lewat Web UI setiap kali server restart.
   - `DEVICE_NAME` — nama perangkat yang tampil di *Perangkat Tertaut* WhatsApp (default: `Chrome (Linux)`).
   - `DEVICE_PLATFORM` — icon platform bawaan WhatsApp: `CHROME` (default), `DESKTOP`, `FIREFOX`, `SAFARI`, `EDGE`, atau `OPERA`.
   - Perubahan `DEVICE_NAME`/`DEVICE_PLATFORM` hanya berlaku untuk **pairing baru** (logout lalu tautkan ulang sekali).
5. Buka **Settings → Networking → Generate Domain**, lalu buka domain tersebut untuk scan QR atau masukkan nomor HP.

File `railway.json` sudah mengatur `overlapSeconds: 0` (mencegah bentrok sesi & korupsi SQLite) dan `drainingSeconds: 15` (memberi waktu shutdown aman).

## Endpoint API

Semua route menggunakan **HTTP Basic Auth** (username bebas, password = `API_KEY`). Semua `POST` wajib mengirim header `Content-Type: application/json`.

| Method | Path | Deskripsi |
| :--- | :--- | :--- |
| `GET` | `/` | Web UI (status, QR / pairing code, webhook, kirim pesan tes, daftar grup) |
| `GET` | `/status` | Status koneksi, JID akun, QR base64, pairing code, dan `webhook_url` |
| `POST` | `/pair` | Minta pairing code: `{"phone": "08123456789"}` atau `628123456789` |
| `POST` | `/webhook` | Set / update URL webhook: `{"url": "https://example.com/hook"}` |
| `GET` | `/groups` | Daftar grup WA yang diikuti (untuk mengambil JID `@g.us`) |
| `POST` | `/send` | Kirim pesan teks ke personal atau grup |
| `POST` | `/logout` | Putuskan & reset sesi untuk login ulang |

### Contoh Kirim Pesan (`POST /send`)

Personal:
```bash
curl -u "admin:$API_KEY" -X POST https://<domain>/send \
  -H "Content-Type: application/json" \
  -d '{"to":"08123456789","text":"Halo dari gateway"}'
```

Grup:
```bash
curl -u "admin:$API_KEY" -X POST https://<domain>/send \
  -H "Content-Type: application/json" \
  -d '{"to":"1203630xxxxxxxxx@g.us","text":"Halo grup!"}'
```

### Payload Webhook Pesan Masuk (`POST` ke `WEBHOOK_URL`)

Hanya pesan teks chat pribadi dan grup yang diteruskan (lampiran/media, status WA, dan newsletter diabaikan). Pengiriman ulang 3× bila gagal atau menerima non-2xx.
```json
{
  "id": "3EB0...",
  "from": "628123456789@s.whatsapp.net",
  "chat": "1203630xxxxxxxxx@g.us",
  "sender_name": "Budi",
  "is_group": true,
  "text": "Halo",
  "timestamp": "2026-12-30T01:00:00Z"
}
```

## Menjalankan Lokal

```bash
go mod tidy
API_KEY=rahasia DB_PATH=./session.db PORT=8080 go run .
```

## Batas yang Perlu Diketahui

- `whatsmeow` bukan library resmi WhatsApp; hindari pengiriman massal/spam untuk meminimalkan risiko pembatasan nomor.
- WhatsApp mengeluarkan perangkat tertaut bila HP utama tidak dipakai >14 hari atau perangkat tertaut tidak aktif >30 hari.
- Perbarui versi `whatsmeow` secara berkala agar tidak terkena `ClientOutdated`.
