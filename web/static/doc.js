const $ = id => document.getElementById(id), host = location.origin;
const esc = s => String(s).replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;');
const J = o => JSON.stringify(o, null, 2), ID = '"account_id":"cs_toko","account_jid":"628111@s.whatsapp.net"';
const R = s => J(JSON.parse('{' + s + '}'));
// [grup, method, path, akses(p=publik,t=token,m=master), fungsi, body, field, respons, error]
const E = [
['Login Web UI','POST','/auth/login','p','Membuat cookie sesi (30 hari).',{key:'<TOKEN>'},'key: API key atau account_token',R('"ok":true,"is_master":true,"account_id":""'),'400 JSON tidak valid; 401 key salah'],
['Login Web UI','GET','/auth/check','p','Mengecek apakah sesi atau token masih berlaku.',null,'',R('"authenticated":true,"is_master":true,"account_id":""'),'Selalu 200; lihat authenticated'],
['Login Web UI','POST','/auth/logout','p','Menghapus cookie sesi.',null,'',R('"ok":true'),''],
['Kunci akun','POST','/auth/bind','t','Mengikat klien ini ke akun lewat cookie (1 tahun). Password dipasang pada pemakaian pertama.',{account_id:'cs_toko',password:'password-akun'},'account_id*; password* (minimal 8 karakter)',R('"ok":true,"account_id":"cs_toko"'),'400 password terlalu pendek; 403 salah; 429 terlalu banyak percobaan'],
['Kunci akun','POST','/auth/unbind','t','Melepas ikatan pada klien ini.',{account_id:'cs_toko'},'account_id*',R('"ok":true,"account_id":"cs_toko"'),'404'],
['Kunci akun','POST','/auth/password','t','Mengganti password. Semua ikatan lama batal.',{account_id:'cs_toko',password:'lama',new_password:'password-baru'},'account_id*; password*; new_password*',R('"ok":true,"account_id":"cs_toko"'),'400; 403 terkunci atau salah; 429'],
['Akun','GET','/accounts','t','Daftar akun. Token akun hanya melihat miliknya.',null,'',R('"is_master":true,"max_accounts":5,"count":1,"accounts":[{'+ID+',"label":"CS Toko","status":"connected","connected":true,"device_name":"Chrome (Linux)","device_platform":"CHROME","webhook_active":false,"group_listen_mode":"all","has_token":true}]'),''],
['Akun','POST','/accounts','m','Membuat akun. Token dibuat terpisah setelah password dipasang.',{id:'cs_toko',label:'CS Toko'},'id*: 2-32 huruf/angka/_/-; label; device_name; device_platform',R('"ok":true,"account_id":"cs_toko","label":"CS Toko"'),'400 id tidak valid atau batas akun; 403 bukan master; 409 id sudah ada'],
['Akun','POST','/accounts/token','m','Membuat atau mengganti token. Token lama langsung mati.',{account_id:'cs_toko'},'account_id (kosong: header, lalu default)',R('"ok":true,"account_id":"cs_toko","account_token":"wa_acc_..."'),'403 bukan master; 404 akun tidak ada'],
['Akun','DELETE','/accounts?account_id=cs_toko','m','Menghapus akun, sesi, dan riwayatnya secara permanen.',{password:'password-akun'},'account_id* (query); password* (password akun target); default tidak bisa dihapus',R('"ok":true,"deleted_account_id":"cs_toko"'),'400 tanpa id/default; 403 bukan master atau password salah/belum dipasang; 404; 429'],
['Koneksi','GET','/status','t','Status, QR (data URI), kode pairing, webhook, riwayat, filter.',null,'',R(ID+',"jid":"628111@s.whatsapp.net","status":"connected","connected":true,"qr_base64":"","pair_code":"","last_error":"","webhook_url":"","webhook_active":false,"webhook_internal_enabled":false,"webhook_internal_count":0,"webhook_internal_limit":50,"history_enabled":true,"history_ttl_hours":168,"group_listen_mode":"all","allowed_groups_count":0'),'404 akun tidak ditemukan'],
['Koneksi','POST','/pair','t','Meminta kode pairing sebagai pengganti scan QR.',{phone:'08123456789'},'phone*: 08... atau 628...',R('"account_id":"cs_toko","pair_code":"ABCD-1234"'),'400 nomor tidak valid atau sudah login; 500 gagal ke server WA'],
['Koneksi','POST','/logout','t','Memutus WhatsApp lalu menyiapkan QR baru. Master wajib menyebut akun.',{account_id:'cs_toko'},'account_id (master: body atau header, harus sama)',R('"ok":true,"account_id":"cs_toko","status":"awaiting_pair","qr_ready":true'),'400 akun tidak disebut/tidak cocok; 404'],
['Pesan','POST','/send','t','Mengirim teks ke nomor atau grup, opsional sebagai balasan. Bila reply_to tidak ada di riwayat, terkirim biasa dengan replied=false.',{to:'08123456789',text:'Halo'},'to*: nomor atau JID (boleh kosong jika reply_to ada di riwayat); text*; reply_to',R('"ok":true,'+ID+',"id":"3EB0XXXX","to":"628123456789@s.whatsapp.net","replied":false,"timestamp":"2027-01-02T07:00:00Z"'),'400 teks/tujuan tidak valid; 503 WA belum terhubung; 500 gagal kirim'],
['Pesan','GET','/messages?chat=628123456789&limit=50','t','Riwayat teks, terbaru dulu. timestamp di sini berupa detik Unix.',null,'chat (nomor/JID); limit: default 50, maks 200',R('"account_id":"cs_toko","enabled":true,"ttl_hours":168,"count":1,"items":[{"id":"3EB0XXXX","chat":"628222@s.whatsapp.net","sender":"628222@s.whatsapp.net","sender_name":"Budi","from_me":false,"is_group":false,"text":"Halo","timestamp":1798873200}]'),'500 gagal membaca database'],
['Pesan','POST','/delete/everyone','t','Menarik pesan untuk semua orang.',{message_id:'3EB0XXXX'},'message_id*; to (wajib jika tidak ada di riwayat); sender (pesan orang lain di grup)',R('"ok":true,"mode":"everyone","id":"3EB0YYYY","target_message_id":"3EB0XXXX","to":"628123456789@s.whatsapp.net"'),'400 data kurang; 503; 500'],
['Pesan','POST','/delete/me','t','Menghapus pesan hanya di akun sendiri.',{message_id:'3EB0XXXX'},'message_id*; to; from_me (default dari riwayat, lalu false); sender; timestamp (detik Unix)',R('"ok":true,"mode":"me","target_message_id":"3EB0XXXX","to":"628123456789@s.whatsapp.net","from_me":true'),'400 data kurang; 503; 500'],
['Grup','GET','/groups','t','Daftar grup yang diikuti.',null,'',R('"account_id":"cs_toko","groups":[{"name":"Tim Gudang","jid":"120363012345678901@g.us"}]'),'503 WA belum terhubung; 500'],
['Grup','GET','/settings/groups','t','Membaca filter grup.',null,'',R('"account_id":"cs_toko","mode":"all","groups":[]'),''],
['Grup','POST','/settings/groups','t','Menyimpan filter. Daftar lama diganti seluruhnya.',{mode:'allowlist',groups:['120363012345678901@g.us']},'mode*: all, allowlist, none; groups: array JID',R('"account_id":"cs_toko","mode":"allowlist","groups":["120363012345678901@g.us"]'),'400 mode salah'],
['Webhook','POST','/webhook','t','Mengatur URL penerima. String kosong mematikan. URL tidak divalidasi server, pastikan benar.',{url:'https://server-anda.example/wa'},'url',R('"account_id":"cs_toko","webhook_url":"https://server-anda.example/wa","webhook_active":true'),'400 JSON tidak valid'],
['Webhook','POST','/webhook/internal/toggle','t','ON/OFF buffer internal. OFF mengosongkan buffer.',{enabled:true},'enabled*: boolean',R('"account_id":"cs_toko","enabled":true,"count":0,"limit":50'),''],
['Webhook','GET','/webhook/internal','t','Membaca maks 50 pesan masuk di RAM. Tidak menghapus.',null,'',R('"account_id":"cs_toko","enabled":true,"count":1,"limit":50,"items":[{"id":"3EB0XXXX","from":"628222@s.whatsapp.net","chat":"628222@s.whatsapp.net","sender_name":"Budi","is_group":false,"text":"Halo","timestamp":"2027-01-02T07:00:00Z"}]'),''],
['Webhook','DELETE','/webhook/internal','t','Mengosongkan buffer.',null,'',R('"account_id":"cs_toko","enabled":true,"count":0,"limit":50'),'']];

let lang = 'curl';
function sample([, m, path, acc, , body]) {
  const tk = $('tk').value || (acc === 'm' ? '<API_KEY>' : '<TOKEN>'), h = {};
  if (acc !== 'p') h.Authorization = 'Bearer ' + tk;
  if (acc === 't' && $('ac').value) h['X-Account-ID'] = $('ac').value;
  if (m === 'POST' || body) h['Content-Type'] = 'application/json';
  const b = m === 'POST' || body ? JSON.stringify(body || {}).replace('<TOKEN>', tk) : '';
  if (lang === 'curl') return [`curl -X ${m} "${host}${path}"`, ...Object.entries(h).map(([k, v]) => `  -H "${k}: ${v}"`), ...(b ? [`  -d '${b}'`] : [])].join(' \\\n');
  if (lang === 'JavaScript') return `const res = await fetch("${host}${path}", {\n  method: "${m}",\n  headers: ${J(h)}${b ? `,\n  body: JSON.stringify(${b})` : ''}\n});\nconst data = await res.json();\nif (!res.ok) throw new Error(data.error);\nconsole.log(data);`;
  return `import json, requests\n\nres = requests.request(\n    "${m}", "${host}${path}",\n    headers=${JSON.stringify(h)},${b ? `\n    data=json.dumps(json.loads('${b}')),` : ''}\n    timeout=30,\n)\nprint(res.status_code, res.json())`;
}
const block = (attr, langs) => `<div class="bar">${langs.map(l => `<button data-l="${l}">${l}</button>`).join('')}<button class="cp">Salin</button></div><pre ${attr}><code></code></pre>`;

const H = `-H "Authorization: Bearer $TOKEN" -H "Content-Type: application/json"`;
const G = [
['Mulai dari nol: akun sampai pesan pertama', `# Di dashboard: masuk dengan API_KEY, pilih akun, pasang password,\n# hubungkan WhatsApp, lalu Akun > Buat token.\nexport HOST=${host} TOKEN=wa_acc_...\n\ncurl $HOST/status -H "Authorization: Bearer $TOKEN"\n\ncurl -X POST $HOST/send ${H} -d '{"to":"08123456789","text":"Halo"}'`],
['Kirim pengumuman ke satu grup', `# Cari JID grup (butuh jq)\nJID=$(curl -s $HOST/groups -H "Authorization: Bearer $TOKEN" | jq -r '.groups[] | select(.name=="Tim Gudang") | .jid')\n\ncurl -X POST $HOST/send ${H} -d "{\\"to\\":\\"$JID\\",\\"text\\":\\"Pengiriman pagi sudah berangkat.\\"}"`],
['Bot balas otomatis dengan polling (Python)', `import os, time, requests\n\nHOST = "${host}"\ns = requests.Session()\ns.headers["Authorization"] = "Bearer " + os.environ["TOKEN"]\ns.post(HOST + "/webhook/internal/toggle", json={"enabled": True}, timeout=30).raise_for_status()\n\nseen = set()  # hilang saat bot restart\nwhile True:\n    items = s.get(HOST + "/webhook/internal", timeout=30).json().get("items") or []\n    for m in reversed(items):\n        if m["id"] in seen:\n            continue\n        seen.add(m["id"])\n        if not m["is_group"] and m["text"].strip().lower() == "ping":\n            s.post(HOST + "/send", json={"reply_to": m["id"], "text": "pong"}, timeout=30)\n    time.sleep(3)`],
['Penerima webhook eksternal (Node.js, tanpa dependensi)', `// node server.js, lalu set URL publiknya lewat POST /webhook\nconst http = require("http");\n\nhttp.createServer((req, res) => {\n  if (req.method !== "POST" || req.url !== "/wa-ganti-dengan-rahasia") {\n    res.writeHead(404).end();\n    return;\n  }\n  let raw = "";\n  req.on("data", c => raw += c);\n  req.on("end", () => {\n    res.writeHead(200).end();   // balas cepat, batas 10 detik\n    const m = JSON.parse(raw);\n    console.log(m.account_id, m.sender_name, m.text);\n  });\n}).listen(3000);`]];
const T = [
['Autentikasi', [['Bearer token (disarankan)', 'Authorization: Bearer <token>'], ['Master key', 'Untuk mengelola daftar akun. Membuka data akun butuh ikatan password (/auth/bind), jika tidak: 403 account_locked'], ['account_token', 'Terkunci ke satu akun'], ['Cookie / Basic Auth', 'Cookie dari /auth/login, atau token sebagai password Basic']]],
['Aturan dan kode status', [['POST ber-auth', 'Wajib Content-Type: application/json, body maks 64 KB'], ['401 / 403', 'Token salah / akun terkunci atau butuh master key'], ['404 / 405 / 415', 'Akun tidak ada / method salah / Content-Type salah'], ['503', 'WhatsApp belum terhubung']]],
['Webhook', [['Isi', 'Hanya teks masuk; grup mengikuti filter'], ['Eksternal', 'POST JSON, 3 kali percobaan (jeda 2 dan 5 detik), batas 10 detik, tanpa tanda tangan: pakai HTTPS dan path rahasia'], ['Internal', '50 pesan terbaru di RAM, hilang saat restart; deduplikasi memakai id'], ['Payload', 'account_id, account_jid, id, from, chat, sender_name, is_group, text, timestamp (RFC3339)']]],
['Environment variables', [['API_KEY / MASTER_API_KEY', 'Salah satu wajib; MASTER menimpa API_KEY'], ['MAX_ACCOUNTS', 'Default 5'], ['MASTER_FULL_ACCESS', 'true = master key membuka semua akun tanpa password (perilaku lama)'], ['RESET_PASSWORD', 'Daftar ID akun yang passwordnya dihapus saat start; hapus setelah dipakai'], ['DB_PATH', 'Default /data/session.db'], ['HISTORY_TTL_HOURS', 'Default 168; 0 = nonaktif'], ['WEBHOOK_URL, WEBHOOK_INTERNAL, ALLOWED_GROUPS', 'Nilai awal akun default'], ['DEVICE_NAME, DEVICE_PLATFORM', 'Identitas perangkat tertaut']]]];

const slug = s => s.toLowerCase().replace(/[^a-z0-9]+/g, '-');
let html = '', toc = '';
const h2 = t => { html += `<h2 id="${slug(t)}">${t}</h2>`; toc += `<strong><a href="#${slug(t)}">${t}</a></strong>`; };
const table = rows => html += `<div class="tw"><table>${rows.map(r => `<tr><th>${esc(r[0])}</th><td>${esc(r[1])}</td></tr>`).join('')}</table></div>`;
T.slice(0, 2).forEach(([t, r]) => { h2(t); table(r); });
h2('Contoh penggunaan');
G.forEach(([t, code], i) => { html += `<p><strong>${t}</strong></p>` + block(`data-g="${i}"`, []); toc += `<a href="#contoh-penggunaan">${t}</a>`; });
let group = '';
E.forEach((e, i) => {
  const [g, m, path, acc, desc, , fields, response, errors] = e, id = slug(m + path), short = path.split('?')[0];
  if (g !== group) { h2(group = g); }
  toc += `<a class="ep" href="#${id}">${m} ${short}</a>`;
  html += `<section id="${id}" data-s="${(m + ' ' + path + ' ' + desc).toLowerCase()}"><h3><b>${m}</b>${short}</h3><p>${esc(desc)} <em>Akses: ${{ p: 'publik', t: 'token akun atau master', m: 'hanya master' }[acc]}.</em></p>`;
  if (fields) table(fields.split('; ').map((f, n) => [n ? 'dan' : 'Parameter', f]));
  html += block(`data-e="${i}"`, ['curl', 'JavaScript', 'Python']) + `<p>Contoh respons sukses</p>` + block(`data-r="${i}"`, []) + (errors ? `<p><small>Error: ${esc(errors)}</small></p>` : '') + '</section>';
});
T.slice(2).forEach(([t, r]) => { h2(t + (t === 'Webhook' ? ': perilaku' : '')); table(r); });
$('body').innerHTML = html; $('toc').innerHTML = toc;

function fill() {
  document.querySelectorAll('pre').forEach(p => { const d = p.dataset; p.firstChild.textContent = d.e ? sample(E[d.e]) : d.r ? E[d.r][7] : G[d.g][1]; });
  document.querySelectorAll('[data-l]').forEach(b => b.setAttribute('aria-pressed', b.dataset.l === lang));
}
document.addEventListener('click', async e => {
  const b = e.target.closest('.bar button'); if (!b) return;
  if (b.dataset.l) { lang = b.dataset.l; const y = b.getBoundingClientRect().top; fill(); scrollBy(0, b.getBoundingClientRect().top - y); return; }
  try { await navigator.clipboard.writeText(b.parentNode.nextElementSibling.textContent); b.textContent = 'Tersalin'; } catch (x) { b.textContent = 'Gagal menyalin'; }
  setTimeout(() => b.textContent = 'Salin', 1500);
});
$('tk').oninput = $('ac').oninput = fill;
$('q').oninput = () => { const q = $('q').value.toLowerCase(); E.forEach(([, m, p, , d]) => { const id = slug(m + p), off = !(m + ' ' + p + ' ' + d).toLowerCase().includes(q); $(id).classList.toggle('hidden', off); document.querySelector(`a[href="#${id}"]`).classList.toggle('hidden', off); }); };
fill();
