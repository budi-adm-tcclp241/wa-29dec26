// Manajemen akun: daftar, buat, token, putuskan, hapus.
const $ = id => document.getElementById(id);
function node(tag, text, cls) { const e = document.createElement(tag); if (text != null) e.textContent = text; if (cls) e.className = cls; return e; }
function say(id, text, kind) { const m = $(id); m.textContent = text || ''; m.className = 'msg ' + (kind || ''); }
const postJSON = (body, acct) => ({ method: 'POST', headers: Object.assign({ 'Content-Type': 'application/json' }, acct ? { 'X-Account-ID': acct } : {}), body: JSON.stringify(body) });

function renderAccounts(d) {
  lastAccounts = d.accounts || [];
  syncLock();
  $('quota').textContent = isMaster ? d.count + ' dari ' + d.max_accounts + ' akun terpakai' : 'Token akun hanya mengelola akunnya sendiri';
  $('createCard').classList.toggle('hidden', !isMaster);
  $('acctList').replaceChildren(...(d.accounts || []).map(a => {
    const row = node('article', null, 'acct'), head = node('div', null, 'row'), dl = node('dl'), act = node('div', null, 'btn-row');
    head.append(node('h3', a.label), node('span', !a.unlocked ? 'Terkunci' : a.connected ? 'Terhubung' : 'Belum terhubung', 'badge ' + (a.unlocked && a.connected ? 'ok' : 'warn')));
    [['ID', a.account_id + (a.account_id === currentAcct ? ' (aktif)' : '')], ['Nomor', (a.account_jid || '').split('@')[0].split(':')[0] || '-'],
     ['Perangkat', a.device_name + ' / ' + a.device_platform], ['Webhook', a.webhook_active ? 'Aktif' : 'Nonaktif'],
     ['Filter grup', a.group_listen_mode], ['Token', a.has_token ? 'Sudah dibuat' : 'Belum ada']]
      .forEach(([k, v]) => { const w = node('div'); w.append(node('dt', k), node('dd', v)); dl.append(w); });
    const btn = (label, fn, cls) => { const b = node('button', label, 'small ' + (cls || 'sec')); b.type = 'button'; b.onclick = fn; act.append(b); };
    btn(a.unlocked ? 'Buka akun' : a.has_password ? 'Masukkan password' : 'Pasang password', () => { $('acctSelect').value = a.account_id; switchAccount(a.account_id); showView('home'); }, ' ');
    if (isMaster && a.unlocked) btn(a.has_token ? 'Reset token' : 'Buat token', () => rotateToken(a.account_id));
    if (a.unlocked && a.connected) btn('Putuskan WhatsApp', () => unlinkAccount(a.account_id));
    if (isMaster && a.account_id !== 'default' && a.account_id === currentAcct && a.unlocked && a.has_password) btn('Hapus akun', () => deleteAccount(a.account_id), 'danger');
    row.append(head, dl, act);
    return row;
  }));
}
function showToken(id, token) { $('tokenBox').classList.remove('hidden'); $('tokenTitle').textContent = 'Token akun ' + id; $('tokenValue').value = token; $('tokenBox').scrollIntoView({ block: 'nearest' }); }
async function copyToken() { try { await navigator.clipboard.writeText($('tokenValue').value); say('acctMsg', 'Token disalin.', 'oktxt'); } catch (e) { $('tokenValue').select(); } }
function closeToken() { $('tokenValue').value = ''; $('tokenBox').classList.add('hidden'); }

async function acctCall(url, opts, done) {
  const res = await safeFetch(url, opts), d = await res.json();
  if (!res.ok) { say('acctMsg', d.error || 'Permintaan gagal', 'err'); return; }
  say('acctMsg', '');
  done(d);
  await loadAccounts(); refresh();
}
function createAccount(e) {
  e.preventDefault();
  const id = $('newAcctId').value.trim();
  acctCall('/accounts', postJSON({ id, label: $('newAcctLabel').value.trim(), device_name: $('newDevName').value.trim(), device_platform: $('newDevPlat').value }),
    d => { e.target.reset(); if (d.account_token) showToken(d.account_id, d.account_token); say('acctMsg', 'Akun dibuat. Pasang passwordnya lewat tombol pada daftar akun.', 'oktxt'); });
}
function rotateToken(id) {
  if (confirm('Buat token baru untuk "' + id + '"? Token lama langsung tidak berlaku.'))
    acctCall('/accounts/token', postJSON({ account_id: id }), d => showToken(id, d.account_token));
}
function unlinkAccount(id) {
  if (confirm('Putuskan WhatsApp dari akun "' + id + '"? Anda perlu scan QR lagi.'))
    acctCall('/logout', postJSON({ account_id: id }, id), () => say('acctMsg', 'WhatsApp diputuskan.', 'oktxt'));
}
function deleteAccount(id) {
  $('delTitle').textContent = 'Hapus akun ' + id; $('delPass').value = ''; say('delErr', ''); $('delDialog').showModal();
}
async function confirmDeleteAccount(e) {
  e.preventDefault();
  const id = currentAcct;
  const res = await safeFetch('/accounts?account_id=' + encodeURIComponent(id), { method: 'DELETE', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ password: $('delPass').value }) });
  const d = await res.json();
  if (!res.ok) { say('delErr', d.error || 'Gagal menghapus akun', 'err'); return; }
  $('delDialog').close(); switchAccount('default'); await loadAccounts(); refresh(); say('acctMsg', 'Akun dihapus.', 'oktxt');
}
