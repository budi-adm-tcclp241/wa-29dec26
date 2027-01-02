// Kunci per akun: ikat browser dengan password, lepas kapan saja.
let lastAccounts = [];
const current = () => lastAccounts.find(a => a.account_id === currentAcct);

function clearAccountView() {
  ['webhook', 'to', 'text', 'replyTo', 'delMsgId', 'delTo', 'delSender'].forEach(i => $(i).value = '');
  ['internalList', 'groupsList', 'qrBox', 'pairCode', 'jid', 'sendMsgRes', 'delMsgRes', 'hookMsg', 'internalMsg', 'topErr'].forEach(i => $(i).textContent = '');
  $('pairCard').classList.add('hidden');
  $('badge').textContent = '...'; $('badge').className = 'badge';
}
function setLock(locked) {
  const a = current(), fresh = a && !a.has_password, app = $('appView');
  if (locked && !app.classList.contains('locked')) { clearAccountView(); if (pollTimer) clearTimeout(pollTimer); $('pollInfo').textContent = ''; }
  app.classList.toggle('locked', locked);
  app.classList.toggle('unbindable', !locked && isMaster && !!a && a.has_password);
  if (!locked) return;
  const name = a ? a.label : currentAcct;
  $('gateTitle').textContent = fresh ? 'Pasang password untuk ' + name : name + ' terkunci';
  $('gateHint').textContent = fresh ? 'Belum ada password. Yang Anda buat sekarang mengunci akun ini dan mengikat browser ini.' : 'Masukkan password akun untuk mengikat browser ini.';
  $('gateAgainBox').classList.toggle('hidden', !fresh);
  $('gateAgain').required = !!fresh;
  $('gateBtn').textContent = fresh ? 'Pasang password dan buka' : 'Buka akun';
}
function syncLock() { const a = current(); if (a) setLock(!a.unlocked); }

async function bindAccount(e) {
  e.preventDefault();
  const password = $('gatePass').value;
  if (current() && !current().has_password && password !== $('gateAgain').value) { say('gateMsg', 'Kedua password belum sama.', 'err'); return; }
  const res = await safeFetch('/auth/bind', postJSON({ account_id: currentAcct, password })), d = await res.json();
  if (!res.ok) { say('gateMsg', d.error || 'Gagal membuka akun', 'err'); return; }
  e.target.reset(); say('gateMsg', '');
  await renderOverview();
  await loadAccounts();
  switchAccount(currentAcct);
}
async function unbindAccount() {
  if (!confirm('Lepas ikatan browser ini? Password diperlukan untuk membuka akun lagi.')) return;
  const res = await safeFetch('/auth/unbind', postJSON({ account_id: currentAcct }));
  if (res.ok) { closeToken(); await renderOverview(); }
}
function openPassword() { $('pwOld').value = $('pwNew').value = ''; say('pwMsg', ''); $('pwDialog').showModal(); }
async function changePassword(e) {
  e.preventDefault();
  const res = await safeFetch('/auth/password', postJSON({ account_id: currentAcct, password: $('pwOld').value, new_password: $('pwNew').value })), d = await res.json();
  if (!res.ok) { say('pwMsg', d.error || 'Gagal mengganti password', 'err'); return; }
  $('pwDialog').close();
}
