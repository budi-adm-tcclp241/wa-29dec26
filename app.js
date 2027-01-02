
    let isMaster = false;
    let currentAcct = 'default';
    let hookLoaded = false;
    let grpLoaded = false;
    let pollTimer = null;

    // Tidak pernah throw; tombol pemicu dikunci selama permintaan non-GET.
    async function safeFetch(url, opts = {}) {
      const el = document.activeElement;
      const btn = opts.method && el && el.tagName === 'BUTTON' ? el : null;
      if (btn) btn.disabled = true;
      try {
        const res = await fetch(url, opts);
        const data = await res.json().catch(() => ({ error: 'Respons server tidak valid (HTTP ' + res.status + ')' }));
        if (res.status === 401 && url !== '/auth/login') showLogin();
        return { ok: res.ok, status: res.status, json: async () => data };
      } catch (e) {
        return { ok: false, status: 0, json: async () => ({ error: 'Tidak dapat menghubungi server. Periksa koneksi lalu coba lagi.' }) };
      } finally {
        if (btn) btn.disabled = false;
      }
    }

    function apiFetch(url, opts = {}) {
      const headers = Object.assign({}, opts.headers || {}, { 'X-Account-ID': currentAcct });
      return safeFetch(url, Object.assign({}, opts, { headers }));
    }

    async function initAuth() {
      try {
        const res = await fetch('/auth/check');
        const d = await res.json();
        if (d.authenticated) {
          isMaster = !!d.is_master;
          if (!isMaster && d.account_id) currentAcct = d.account_id;
          showApp();
        } else {
          showLogin();
        }
      } catch (e) {
        showLogin();
      }
    }

    function showLogin() {
      if (pollTimer) clearTimeout(pollTimer);
      document.getElementById('loginView').classList.remove('hidden');
      document.getElementById('appView').classList.add('hidden');
    }

    async function showApp() {
      document.getElementById('loginView').classList.add('hidden');
      document.getElementById('appView').classList.remove('hidden');
      if (isMaster) {
        document.getElementById('toggleAddAcctBtn').classList.remove('hidden');
      } else {
        document.getElementById('toggleAddAcctBtn').classList.add('hidden');
      }
      await loadAccounts();
      refresh();
    }

    async function doLogin(e) {
      e.preventDefault();
      const key = document.getElementById('loginKey').value.trim();
      const msg = document.getElementById('loginMsg');
      msg.textContent = '';
      const res = await safeFetch('/auth/login', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ key })
      });
      const d = await res.json();
      if (!res.ok) {
        msg.textContent = d.error || 'Login gagal';
        return;
      }
      isMaster = !!d.is_master;
      currentAcct = d.account_id || 'default';
      document.getElementById('loginKey').value = '';
      showApp();
    }

    async function doUILogout() {
      await safeFetch('/auth/logout', { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: '{}' });
      showLogin();
    }

    async function loadAccounts() {
      try {
        const res = await safeFetch('/accounts');
        if (res.status === 401) { showLogin(); return; }
        const d = await res.json();
        const sel = document.getElementById('acctSelect');
        sel.innerHTML = '';
        (d.accounts || []).forEach(a => {
          const opt = document.createElement('option');
          opt.value = a.account_id;
          opt.textContent = a.label + ' (' + a.account_id + ')' + (a.connected ? ' ✓' : '');
          sel.appendChild(opt);
        });
        if (d.accounts && d.accounts.length) {
          if (!d.accounts.some(a => a.account_id === currentAcct)) {
            currentAcct = d.accounts[0].account_id;
          }
          sel.value = currentAcct;
        }
      } catch (e) {}
    }

    function switchAccount(id) {
      currentAcct = id;
      hookLoaded = false;
      grpLoaded = false;
      document.getElementById('internalList').innerHTML = '';
      document.getElementById('grpPicker').innerHTML = '';
      refresh();
    }

    function toggleAddAccount() {
      document.getElementById('addAcctBox').classList.toggle('hidden');
    }

    async function createAccount() {
      const id = document.getElementById('newAcctId').value.trim();
      const label = document.getElementById('newAcctLabel').value.trim();
      const msg = document.getElementById('acctMsg');
      msg.className = 'msg';
      msg.textContent = 'Membuat akun...';
      const res = await safeFetch('/accounts', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ id, label })
      });
      const d = await res.json();
      if (!res.ok) {
        msg.className = 'msg err';
        msg.textContent = d.error || 'Gagal membuat akun';
        return;
      }
      msg.className = 'msg oktxt';
      msg.textContent = 'Akun dibuat! Token (simpan sekarang): ' + d.account_token;
      document.getElementById('newAcctId').value = '';
      document.getElementById('newAcctLabel').value = '';
      currentAcct = d.account_id;
      await loadAccounts();
      switchAccount(currentAcct);
    }

    async function rotateToken() {
      if (!confirm('Buat token baru untuk akun "' + currentAcct + '"? Token lama langsung tidak berlaku.')) return;
      const msg = document.getElementById('acctMsg');
      const res = await safeFetch('/accounts/token', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ account_id: currentAcct })
      });
      const d = await res.json();
      if (!res.ok) {
        msg.className = 'msg err';
        msg.textContent = d.error || 'Gagal membuat token';
        return;
      }
      msg.className = 'msg oktxt';
      msg.textContent = 'Token baru (' + d.account_id + '): ' + d.account_token;
    }

    function scheduleNext(isConnected) {
      if (pollTimer) clearTimeout(pollTimer);
      if (document.hidden) {
        document.getElementById('pollInfo').textContent = 'Pembaruan otomatis dijeda (tab tidak aktif)';
        return;
      }
      const ms = isConnected ? 30000 : 5000;
      document.getElementById('pollInfo').textContent = 'Cek status tiap ' + (ms / 1000) + ' dtk';
      pollTimer = setTimeout(refresh, ms);
    }

    function updateHookBadge(active) {
      const hb = document.getElementById('hookBadge');
      hb.textContent = active ? 'Aktif' : 'Nonaktif';
      hb.className = active ? 'badge ok' : 'badge';
    }

    function updateInternalUI(enabled, count, limit) {
      document.getElementById('internalSwitch').checked = !!enabled;
      const ib = document.getElementById('internalBadge');
      ib.textContent = enabled ? 'Aktif' : 'Nonaktif';
      ib.className = enabled ? 'badge ok' : 'badge';
      document.getElementById('internalInfo').textContent = 'Buffer RAM maks ' + (limit || 50) + ' pesan (' + (count || 0) + '/' + (limit || 50) + ')';
    }

    async function refresh() {
      let isConnected = false;
      try {
        const res = await apiFetch('/status');
        if (res.status === 401) { showLogin(); return; }
        const d = await res.json();
        if (!res.ok) { document.getElementById('topErr').textContent = d.error || 'Gagal memuat status'; scheduleNext(false); return; }
        const badge = document.getElementById('badge');
        const pairCard = document.getElementById('pairCard');
        const logoutBtn = document.getElementById('logoutBtn');
        const jid = document.getElementById('jid');
        document.getElementById('topErr').textContent = d.last_error || '';
        updateHookBadge(!!d.webhook_active);
        updateInternalUI(!!d.webhook_internal_enabled, d.webhook_internal_count || 0, d.webhook_internal_limit || 50);
        if (d.group_listen_mode) {
          const mb = document.getElementById('grpModeBadge');
          mb.textContent = d.group_listen_mode === 'allowlist'
            ? 'allowlist (' + (d.allowed_groups_count || 0) + ')'
            : d.group_listen_mode;
          mb.className = d.group_listen_mode === 'all' ? 'badge' : 'badge ok';
        }
        if (!hookLoaded) {
          document.getElementById('webhook').value = d.webhook_url || '';
          hookLoaded = true;
        }
        if (!grpLoaded) {
          loadGroupFilter();
          grpLoaded = true;
        }
        if (d.status === 'connected') {
          isConnected = true;
          badge.textContent = 'Terhubung';
          badge.className = 'badge ok';
          jid.textContent = (d.account_id ? '[' + d.account_id + '] ' : '') + (d.jid || 'Terhubung');
          pairCard.classList.add('hidden');
          logoutBtn.classList.remove('hidden');
        } else if (d.status === 'disconnected') {
          badge.textContent = 'Terputus';
          badge.className = 'badge err';
          jid.textContent = '[' + d.account_id + '] Sesi terputus';
          pairCard.classList.add('hidden');
          logoutBtn.classList.remove('hidden');
        } else if (d.status === 'reconnecting') {
          badge.textContent = 'Menyambung ulang...';
          badge.className = 'badge warn';
          jid.textContent = '[' + d.account_id + '] ' + (d.jid || '');
          pairCard.classList.add('hidden');
          logoutBtn.classList.remove('hidden');
        } else {
          badge.textContent = 'Belum terhubung';
          badge.className = 'badge warn';
          jid.textContent = '[' + d.account_id + '] Scan QR atau masukkan nomor HP';
          pairCard.classList.remove('hidden');
          logoutBtn.classList.add('hidden');
          const qrBox = document.getElementById('qrBox');
          qrBox.innerHTML = d.qr_base64 ? '<img src="' + d.qr_base64 + '" alt="QR WhatsApp" />' : 'Menunggu QR code...';
          const pc = document.getElementById('pairCode');
          if (d.pair_code) { pc.textContent = d.pair_code; pc.classList.remove('hidden'); }
          else { pc.classList.add('hidden'); }
        }
      } catch (e) {}
      renderOverview();
      scheduleNext(isConnected);
    }

    document.addEventListener('visibilitychange', () => { if (!document.hidden && !document.getElementById('appView').classList.contains('hidden')) refresh(); });

    async function requestPair() {
      const phone = document.getElementById('phone').value.trim();
      const msg = document.getElementById('pairMsg');
      msg.className = 'msg';
      msg.textContent = 'Meminta kode pairing...';
      const res = await apiFetch('/pair', { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ phone }) });
      const d = await res.json();
      if (!res.ok) { msg.className = 'msg err'; msg.textContent = d.error || 'Gagal meminta kode pairing'; return; }
      msg.className = 'msg oktxt'; msg.textContent = 'Masukkan kode ini di Perangkat Tertaut WhatsApp:';
      const pc = document.getElementById('pairCode'); pc.textContent = d.pair_code; pc.classList.remove('hidden');
    }

    async function saveWebhook(disable) {
      const input = document.getElementById('webhook');
      const url = disable ? '' : input.value.trim();
      const msg = document.getElementById('hookMsg');
      const res = await apiFetch('/webhook', { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ url }) });
      const d = await res.json();
      if (res.ok) {
        if (disable) input.value = '';
        updateHookBadge(!!d.webhook_active);
        msg.className = 'msg oktxt';
        msg.textContent = d.webhook_active ? 'Webhook diaktifkan.' : 'Webhook dinonaktifkan.';
      } else {
        msg.className = 'msg err';
        msg.textContent = d.error || 'Gagal menyimpan webhook.';
      }
    }

    async function toggleInternalWebhook(enabled) {
      const msg = document.getElementById('internalMsg');
      const res = await apiFetch('/webhook/internal/toggle', { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ enabled }) });
      const d = await res.json();
      if (res.ok) {
        updateInternalUI(!!d.enabled, d.count || 0, d.limit || 50);
        if (!d.enabled) document.getElementById('internalList').innerHTML = '';
        msg.className = 'msg oktxt';
        msg.textContent = d.enabled ? 'Webhook internal diaktifkan.' : 'Webhook internal dinonaktifkan.';
      } else {
        document.getElementById('internalSwitch').checked = !enabled;
        msg.className = 'msg err';
        msg.textContent = d.error || 'Gagal mengubah status.';
      }
    }

    async function loadInternalWebhook() {
      const msg = document.getElementById('internalMsg');
      const box = document.getElementById('internalList');
      box.innerHTML = '';
      const res = await apiFetch('/webhook/internal');
      const d = await res.json();
      if (!res.ok) { msg.className = 'msg err'; msg.textContent = d.error || 'Gagal memuat pesan.'; return; }
      updateInternalUI(!!d.enabled, d.count || 0, d.limit || 50);
      if (!d.items || !d.items.length) {
        msg.className = 'msg';
        msg.textContent = d.enabled ? 'Belum ada pesan teks masuk di buffer.' : 'Webhook internal sedang nonaktif.';
        return;
      }
      msg.textContent = '';
      d.items.forEach(item => {
        const el = document.createElement('div');
        el.className = 'hook-item';
        const hdr = document.createElement('strong');
        hdr.textContent = (item.sender_name || item.from) + (item.is_group ? ' [Grup]' : '') + ' · ' + item.timestamp;
        const meta = document.createElement('div');
        meta.className = 'muted';
        meta.textContent = 'id: ' + item.id + ' | chat: ' + item.chat;
        const txt = document.createElement('div');
        txt.style.marginTop = '4px';
        txt.textContent = item.text;
        el.appendChild(hdr); el.appendChild(meta); el.appendChild(txt);
        box.appendChild(el);
      });
    }

    async function clearInternalWebhook() {
      if (!confirm('Bersihkan semua pesan di buffer?')) return;
      const res = await apiFetch('/webhook/internal', { method: 'DELETE' });
      const d = await res.json();
      if (res.ok) {
        updateInternalUI(!!d.enabled, 0, d.limit || 50);
        document.getElementById('internalList').innerHTML = '';
        document.getElementById('internalMsg').className = 'msg oktxt';
        document.getElementById('internalMsg').textContent = 'Buffer dibersihkan.';
      }
    }

    async function loadGroupFilter() {
      const res = await apiFetch('/settings/groups');
      if (!res.ok) return;
      const d = await res.json();
      document.getElementById('grpMode').value = d.mode || 'all';
      document.getElementById('grpAllowlist').value = (d.groups || []).join('\n');
    }

    async function saveGroupFilter() {
      const mode = document.getElementById('grpMode').value;
      const groups = document.getElementById('grpAllowlist').value.split('\n').map(s => s.trim()).filter(Boolean);
      const msg = document.getElementById('grpFilterMsg');
      const res = await apiFetch('/settings/groups', { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ mode, groups }) });
      const d = await res.json();
      if (!res.ok) { msg.className = 'msg err'; msg.textContent = d.error || 'Gagal menyimpan filter.'; return; }
      document.getElementById('grpAllowlist').value = (d.groups || []).join('\n');
      const mb = document.getElementById('grpModeBadge');
      mb.textContent = d.mode === 'allowlist' ? 'allowlist (' + (d.groups || []).length + ')' : d.mode;
      mb.className = d.mode === 'all' ? 'badge' : 'badge ok';
      msg.className = 'msg oktxt';
      msg.textContent = 'Filter grup disimpan: mode ' + d.mode + ' (' + (d.groups || []).length + ' grup).';
    }

    async function pickGroups() {
      const box = document.getElementById('grpPicker');
      box.innerHTML = '<div class="muted">Memuat daftar grup...</div>';
      const res = await apiFetch('/groups');
      const d = await res.json();
      if (!res.ok) { box.innerHTML = '<div role="status" class="msg err">' + (d.error || 'Gagal memuat grup') + '</div>'; return; }
      const selected = new Set(document.getElementById('grpAllowlist').value.split('\n').map(s => s.trim()).filter(Boolean));
      box.innerHTML = '';
      (d.groups || []).forEach(g => {
        const row = document.createElement('label');
        row.className = 'group-item';
        row.style.display = 'flex';
        row.style.alignItems = 'center';
        row.style.gap = '8px';
        const cb = document.createElement('input');
        cb.type = 'checkbox'; cb.style.width = 'auto'; cb.style.margin = '0';
        cb.checked = selected.has(g.jid);
        cb.onchange = () => {
          const cur = new Set(document.getElementById('grpAllowlist').value.split('\n').map(s => s.trim()).filter(Boolean));
          if (cb.checked) cur.add(g.jid); else cur.delete(g.jid);
          document.getElementById('grpAllowlist').value = Array.from(cur).join('\n');
        };
        const txt = document.createElement('span');
        txt.textContent = g.name + ' (' + g.jid + ')';
        row.appendChild(cb); row.appendChild(txt);
        box.appendChild(row);
      });
    }

    async function sendMsg() {
      const to = document.getElementById('to').value.trim();
      const text = document.getElementById('text').value;
      const reply_to = document.getElementById('replyTo').value.trim();
      const out = document.getElementById('sendMsgRes');
      out.className = 'msg'; out.textContent = 'Mengirim...';
      const payload = { to, text };
      if (reply_to) payload.reply_to = reply_to;
      const res = await apiFetch('/send', { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify(payload) });
      const d = await res.json();
      if (!res.ok) { out.className = 'msg err'; out.textContent = d.error || 'Gagal kirim'; return; }
      out.className = 'msg oktxt';
      const info = reply_to ? (d.replied ? ' [reply]' : ' [pesan biasa — reply_to tidak ditemukan]') : '';
      out.textContent = 'Terkirim ke ' + d.to + info + ' (ID: ' + d.id + ')';
      document.getElementById('text').value = '';
    }

    async function deleteMsg(mode) {
      const message_id = document.getElementById('delMsgId').value.trim();
      const to = document.getElementById('delTo').value.trim();
      const sender = document.getElementById('delSender').value.trim();
      const from_me = document.getElementById('delFromMe').checked;
      const out = document.getElementById('delMsgRes');
      if (!message_id) { out.className = 'msg err'; out.textContent = 'Isi ID pesan terlebih dahulu.'; return; }
      if (mode === 'everyone' && !confirm('Hapus pesan ini untuk semua orang? Tindakan ini tidak bisa dibatalkan.')) return;
      out.className = 'msg'; out.textContent = 'Memproses...';
      const endpoint = mode === 'everyone' ? '/delete/everyone' : '/delete/me';
      const payload = mode === 'everyone' ? { to, message_id, sender } : { to, message_id, from_me, sender };
      const res = await apiFetch(endpoint, { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify(payload) });
      const d = await res.json();
      if (!res.ok) { out.className = 'msg err'; out.textContent = d.error || 'Gagal menghapus'; return; }
      out.className = 'msg oktxt';
      out.textContent = (mode === 'everyone' ? 'Hapus untuk semua berhasil' : 'Hapus untuk saya berhasil') + ' (' + d.target_message_id + ')';
    }

    async function loadGroups() {
      const box = document.getElementById('groupsList');
      box.innerHTML = '<div class="muted">Memuat grup...</div>';
      const res = await apiFetch('/groups');
      const d = await res.json();
      if (!res.ok) { box.innerHTML = '<div role="status" class="msg err">' + (d.error || 'Gagal memuat grup') + '</div>'; return; }
      box.innerHTML = '';
      (d.groups || []).forEach(g => {
        const el = document.createElement('div');
        el.className = 'group-item';
        el.textContent = g.name + ' (' + g.jid + ')';
        el.onclick = () => { document.getElementById('to').value = g.jid; };
        box.appendChild(el);
      });
    }

    async function doLogout() {
      const target = currentAcct;
      if (!confirm('Logout sesi WhatsApp untuk akun "' + target + '"?')) return;
      document.getElementById('topErr').textContent = '';
      document.getElementById('qrBox').textContent = 'Menyiapkan QR code baru untuk ' + target + '...';
      const res = await apiFetch('/logout', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ account_id: target })
      });
      const d = await res.json();
      if (!res.ok) {
        document.getElementById('topErr').textContent = d.error || 'Gagal logout';
        return;
      }
      await loadAccounts();
      await refresh();
      if (!d.qr_ready) {
        setTimeout(() => { if (currentAcct === target) refresh(); }, 1000);
        setTimeout(() => { if (currentAcct === target) refresh(); }, 2500);
      }
    }

  
    // ---------- Navigasi & ringkasan ----------
    function showView(name) {
      const btn = document.querySelector('nav [data-view="' + name + '"]') || document.querySelector('nav [data-view="home"]');
      const view = btn.dataset.view;
      document.querySelectorAll('[data-page]').forEach(s => s.classList.toggle('hidden', s.dataset.page !== view));
      document.querySelectorAll('nav button').forEach(b => b.setAttribute('aria-current', b === btn ? 'page' : 'false'));
      document.getElementById('title').textContent = btn.textContent;
      history.replaceState(null, '', '#' + view);
    }
    document.querySelectorAll('nav button').forEach(b => b.onclick = () => showView(b.dataset.view));

    async function renderOverview() {
      const res = await safeFetch('/accounts');
      if (!res.ok) return;
      const d = await res.json();
      const list = d.accounts || [];
      document.getElementById('sConn').textContent = list.filter(a => a.connected).length + ' / ' + list.length;
      const rows = document.getElementById('acctRows');
      rows.textContent = '';
      list.forEach(a => {
        const tr = rows.insertRow();
        [a.label + ' (' + a.account_id + ')', a.connected ? 'Terhubung' : 'Belum terhubung', a.webhook_active ? 'Aktif' : 'Nonaktif', a.group_listen_mode]
          .forEach(v => { tr.insertCell().textContent = v; });
      });
    }
    // Kartu ringkasan mengikuti badge milik akun aktif.
    [['hookBadge', 'sHook'], ['internalBadge', 'sInt'], ['grpModeBadge', 'sGrp']].forEach(([from, to]) => {
      const src = document.getElementById(from);
      new MutationObserver(() => { document.getElementById(to).textContent = src.textContent; })
        .observe(src, { childList: true, characterData: true, subtree: true });
    });
    showView(location.hash.slice(1));
    initAuth();
