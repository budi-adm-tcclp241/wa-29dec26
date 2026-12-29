# wa-29dec26

WA gateway ringan (*seamless slim*) satu akun berbasis Go + `whatsmeow`:
- **Web UI simpel** (tanpa login/password)
- **Tautkan perangkat** via **QR Code** atau **Pairing Code nomor HP**
- **Sesi awet** disimpan di SQLite (khusus kredensial & kunci sesi, **tanpa menyimpan riwayat pesan**)
- **Teks saja** — kirim pesan ke personal maupun grup, dan teruskan pesan teks masuk ke Webhook

## Deploy ke Railway (CI/CD Otomatis)

1. Buka [Railway](https://railway.app) → **New Project** → **Deploy from GitHub repo** → pilih `diarmacpro/wa-29dec26`.
2. Tambahkan **Volume** di service tersebut:
   - **Mount Path:** `/data`
   - Agar sesi login tersimpan di `/data/session.db` dan tidak hilang saat redeploy.
3. *(Opsional)* Tambahkan Environment Variable:
   - `WEBHOOK_URL` — URL tujuan untuk menerima pesan teks masuk (bisa juga diubah langsung dari Web UI).
4. Buka **Settings → Networking → Generate Domain**, lalu buka domain tersebut untuk scan QR atau masukkan nomor HP.

File `railway.json` sudah mengatur `overlapSeconds: 0` sehingga container lama dimatikan dulu sebelum container baru jalan (mencegah bentrok sesi WA dan korupsi SQLite).

## Endpoint API

| Method | Path | Deskripsi |
| :--- | :--- | :--- |
| `GET` | `/` | Web UI (status, QR / pairing code, webhook, kirim pesan tes, daftar grup) |
| `GET` | `/status` | Status koneksi, JID akun, QR base64, pairing code, dan `webhook_url` |
| `POST` | `/pair` | Minta pairing code: `{"phone": "628123456789"}` |
| `POST` | `/webhook` | Set / update URL webhook: `{"url": "https://example.com/hook"}` |
| `GET` | `/groups` | Daftar grup WA yang diikuti (untuk mengambil JID `@g.us`) |
| `POST` | `/send` | Kirim pesan teks ke personal atau grup |
| `POST` | `/logout` | Putuskan & reset sesi untuk login ulang |

### Contoh Kirim Pesan (`POST /send`)

Personal:
```json
{
  "to": "628123456789",
  "text": "Halo dari gateway"
}
```

Grup:
```json
{
  "to": "1203630xxxxxxxxx@g.us",
  "text": "Halo grup!"
}
```

### Payload Webhook Pesan Masuk (`POST` ke `WEBHOOK_URL`)

Hanya pesan teks yang diteruskan (lampiran/media diabaikan):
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
DB_PATH=./session.db PORT=8080 go run .
```
