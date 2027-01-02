// Halaman grup: pilih berdasarkan nama, bukan mengetik ID.
let grpAll = [], grpSel = new Set(), grpSaved = '', grpListed = false;
const grpMode = () => document.querySelector('input[name=grpMode]:checked').value;
const grpState = () => grpMode() + '|' + [...grpSel].sort().join(',');

function resetGroups() { grpAll = []; grpSel = new Set(); grpSaved = ''; grpListed = false; $('grpSearch').value = ''; say('grpFilterMsg', ''); renderGroups(); }
function applyFilter(d) {
  document.querySelector('input[name=grpMode][value="' + (d.mode || 'all') + '"]').checked = true;
  grpSel = new Set(d.groups || []); grpSaved = grpState(); renderGroups();
}
async function loadGroupFilter() {
  const acct = currentAcct, res = await apiFetch('/settings/groups');
  if (!res.ok || acct !== currentAcct) return;
  applyFilter(await res.json()); loadGroupNames();
}
async function loadGroupNames() {
  const acct = currentAcct;
  say('grpLoadMsg', 'Memuat daftar grup...');
  const res = await apiFetch('/groups'), d = await res.json();
  if (acct !== currentAcct) return;
  grpListed = res.ok; grpAll = res.ok ? (d.groups || []).sort((a, b) => a.name.localeCompare(b.name)) : [];
  say('grpLoadMsg', res.ok ? '' : (d.error || 'Gagal memuat grup') + '. Hubungkan WhatsApp, lalu tekan Muat ulang.', res.ok ? '' : 'err');
  renderGroups();
}
function visibleGroups() {
  const q = $('grpSearch').value.trim().toLowerCase(), known = new Set(grpAll.map(g => g.jid));
  const extra = [...grpSel].filter(j => !known.has(j)).map(jid => ({ jid, name: grpListed ? 'Tidak ada di daftar grup' : 'Nama belum dimuat' }));
  return extra.concat(grpAll).filter(g => (g.name + g.jid).toLowerCase().includes(q));
}
function renderGroups() {
  const list = visibleGroups();
  $('grpPicker').replaceChildren(...list.map(g => {
    const row = node('label', null, 'grp'), cb = node('input'), t = node('span');
    cb.type = 'checkbox'; cb.checked = grpSel.has(g.jid);
    cb.onchange = () => { cb.checked ? grpSel.add(g.jid) : grpSel.delete(g.jid); updateGroupBar(); };
    t.append(node('strong', g.name || '(tanpa nama)'), node('small', g.jid));
    row.append(cb, t);
    return row;
  }));
  if (!list.length) $('grpPicker').append(node('p', grpAll.length ? 'Tidak ada grup yang cocok.' : 'Belum ada grup untuk ditampilkan.', 'muted'));
  updateGroupBar();
}
function updateGroupBar() {
  $('grpPanel').classList.toggle('hidden', grpMode() !== 'allowlist');
  const dirty = grpSaved && grpState() !== grpSaved;
  $('grpCount').textContent = (grpMode() === 'allowlist' ? grpSel.size + ' grup dipilih' : '') + (dirty ? ' Belum disimpan.' : '');
  $('grpSave').disabled = !dirty;
}
function selectVisible(on) { visibleGroups().forEach(g => on ? grpSel.add(g.jid) : grpSel.delete(g.jid)); renderGroups(); }
function addGroupManual() {
  const raw = $('grpManual').value.trim(), jid = raw.includes('@') ? raw : raw + '@g.us';
  if (!/^[0-9]{8,}(-[0-9]+)?@g\.us$/.test(jid)) { say('grpFilterMsg', 'ID grup tidak valid. Contoh: 120363012345678901@g.us', 'err'); return; }
  grpSel.add(jid); $('grpManual').value = ''; say('grpFilterMsg', ''); renderGroups();
}
async function saveGroupFilter() {
  const mode = grpMode();
  if (mode === 'allowlist' && !grpSel.size) { say('grpFilterMsg', 'Pilih minimal satu grup, atau gunakan mode "Tidak ada grup".', 'err'); return; }
  const res = await apiFetch('/settings/groups', postJSON({ mode, groups: [...grpSel] })), d = await res.json();
  if (!res.ok) { say('grpFilterMsg', d.error || 'Gagal menyimpan', 'err'); return; }
  applyFilter(d);
  const b = $('grpModeBadge'); b.textContent = d.mode === 'allowlist' ? 'allowlist (' + d.groups.length + ')' : d.mode;
  say('grpFilterMsg', 'Filter grup disimpan.', 'oktxt');
}
