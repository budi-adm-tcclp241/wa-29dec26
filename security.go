package main

// Kunci per akun: master key saja tidak cukup untuk membuka isi akun.

import (
	"crypto/hmac"
	"crypto/pbkdf2"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"log"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	bindCookiePrefix = "wa_bind_"
	bindTTL          = 365 * 24 * time.Hour
	passIterations   = 310000
	minPassLen       = 8
	maxPassFails     = 5
	passLockout      = 5 * time.Minute
)

type passFail struct {
	count int
	until time.Time
}

var (
	passMu    sync.Mutex // menjaga passFails dan membatasi PBKDF2 satu per satu
	passFails = map[string]*passFail{}
)

func masterFullAccess() bool { return strings.EqualFold(os.Getenv("MASTER_FULL_ACCESS"), "true") }

// initSecurity menambah kolom password dan menjalankan RESET_PASSWORD (pemulihan lupa password).
func (m *Manager) initSecurity() error {
	_, err := m.metaDB.Exec(`ALTER TABLE accounts ADD COLUMN pass_hash TEXT NOT NULL DEFAULT ''`)
	if err != nil && !strings.Contains(err.Error(), "duplicate column") {
		return err
	}
	for _, id := range strings.Split(os.Getenv("RESET_PASSWORD"), ",") {
		if id = strings.TrimSpace(id); id == "" {
			continue
		}
		if _, err := m.metaDB.Exec(`UPDATE accounts SET pass_hash = '' WHERE id = ?`, id); err != nil {
			return err
		}
		log.Printf("[%s] password akun direset. Hapus RESET_PASSWORD setelah ini.", id)
	}
	return nil
}

func (m *Manager) passHash(id string) (string, error) {
	var h string
	err := m.metaDB.QueryRow(`SELECT pass_hash FROM accounts WHERE id = ?`, id).Scan(&h)
	return h, err
}

func hashPassword(pass string, salt []byte) string {
	key, err := pbkdf2.Key(sha256.New, pass, salt, passIterations, 32)
	if err != nil {
		return ""
	}
	return hex.EncodeToString(salt) + "$" + hex.EncodeToString(key)
}

func newPasswordHash(pass string) string {
	salt := make([]byte, 16)
	if _, err := rand.Read(salt); err != nil {
		return ""
	}
	return hashPassword(pass, salt)
}

func passwordMatches(stored, pass string) bool {
	saltHex, _, ok := strings.Cut(stored, "$")
	salt, err := hex.DecodeString(saltHex)
	if !ok || err != nil {
		return false
	}
	return subtle.ConstantTimeCompare([]byte(stored), []byte(hashPassword(pass, salt))) == 1
}

// bindSignature memuat hash password: ganti/reset password membatalkan semua ikatan,
// dan pemegang API_KEY tidak bisa memalsukan cookie tanpa isi database.
func (m *Manager) bindSignature(id, hash, exp string) string {
	mac := hmac.New(sha256.New, m.cookieSecret)
	mac.Write([]byte("bind|" + id + "|" + exp + "|" + hash))
	return hex.EncodeToString(mac.Sum(nil))
}

func (m *Manager) isBound(r *http.Request, id string) bool {
	c, err := r.Cookie(bindCookiePrefix + id)
	if err != nil {
		return false
	}
	exp, sig, ok := strings.Cut(c.Value, ".")
	until, err := strconv.ParseInt(exp, 10, 64)
	if !ok || err != nil || time.Now().Unix() > until {
		return false
	}
	hash, err := m.passHash(id)
	return err == nil && hash != "" && hmac.Equal([]byte(sig), []byte(m.bindSignature(id, hash, exp)))
}

// canAccess: token akun hanya untuk akunnya; master butuh ikatan password.
func (m *Manager) canAccess(r *http.Request, info AuthInfo, id string) bool {
	if !info.IsMaster {
		return info.AccountID == id
	}
	return masterFullAccess() || m.isBound(r, id)
}

func (m *Manager) setBindCookie(w http.ResponseWriter, r *http.Request, id, value string, maxAge int) {
	http.SetCookie(w, &http.Cookie{
		Name: bindCookiePrefix + id, Value: value, Path: "/", MaxAge: maxAge,
		HttpOnly: true, SameSite: http.SameSiteStrictMode, Secure: m.isRequestSecure(r),
	})
}

func writeLocked(w http.ResponseWriter, id string) {
	writeJSON(w, http.StatusForbidden, map[string]string{
		"error": "akun terkunci: masukkan password akun atau gunakan account_token", "code": "account_locked", "account_id": id,
	})
}

// checkPassword memverifikasi dengan pembatasan percobaan. Panggil dengan passMu terkunci.
func checkPassword(w http.ResponseWriter, id, stored, pass string) bool {
	f := passFails[id]
	if f == nil {
		f = &passFail{}
		passFails[id] = f
	}
	if time.Now().Before(f.until) {
		writeJSON(w, http.StatusTooManyRequests, map[string]string{"error": "terlalu banyak percobaan, coba lagi dalam 5 menit"})
		return false
	}
	if !passwordMatches(stored, pass) {
		if f.count++; f.count >= maxPassFails {
			f.count, f.until = 0, time.Now().Add(passLockout)
		}
		writeJSON(w, http.StatusForbidden, map[string]string{"error": "password salah"})
		return false
	}
	delete(passFails, id)
	return true
}

// handleBinding melayani /auth/bind, /auth/unbind, dan /auth/password.
func (m *Manager) handleBinding(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "gunakan POST"})
		return
	}
	r.Body = http.MaxBytesReader(w, r.Body, maxBodyBytes)
	var req struct {
		AccountID   string `json:"account_id"`
		Password    string `json:"password"`
		NewPassword string `json:"new_password"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "JSON tidak valid"})
		return
	}
	info, id := getAuth(r), strings.TrimSpace(req.AccountID)
	if m.getSession(id) == nil || (!info.IsMaster && info.AccountID != id) {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "akun tidak ditemukan"})
		return
	}
	if r.URL.Path == "/auth/unbind" {
		m.setBindCookie(w, r, id, "", -1)
		writeJSON(w, http.StatusOK, map[string]interface{}{"ok": true, "account_id": id})
		return
	}

	passMu.Lock()
	defer passMu.Unlock()
	hash, err := m.passHash(id)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "gagal membaca data akun"})
		return
	}
	change := r.URL.Path == "/auth/password"
	next := req.Password
	if change {
		next = req.NewPassword
		if hash == "" || !m.canAccess(r, info, id) {
			writeLocked(w, id)
			return
		}
	}
	if (change || hash == "") && len(next) < minPassLen {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "password minimal 8 karakter"})
		return
	}
	if hash != "" && !checkPassword(w, id, hash, req.Password) {
		return
	}
	if change || hash == "" {
		fresh := newPasswordHash(next)
		if fresh == "" {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "gagal membuat hash password"})
			return
		}
		if _, err := m.metaDB.Exec(`UPDATE accounts SET pass_hash = ? WHERE id = ?`, fresh, id); err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "gagal menyimpan password"})
			return
		}
		hash = fresh
	}
	exp := strconv.FormatInt(time.Now().Add(bindTTL).Unix(), 10)
	m.setBindCookie(w, r, id, exp+"."+m.bindSignature(id, hash, exp), int(bindTTL/time.Second))
	writeJSON(w, http.StatusOK, map[string]interface{}{"ok": true, "account_id": id})
}

// confirmDelete: API_KEY saja tidak boleh menghapus akun; password akun target wajib.
func (m *Manager) confirmDelete(w http.ResponseWriter, r *http.Request, id string) bool {
	if masterFullAccess() {
		return true
	}
	r.Body = http.MaxBytesReader(w, r.Body, maxBodyBytes)
	var req struct {
		Password string `json:"password"`
	}
	_ = json.NewDecoder(r.Body).Decode(&req)
	passMu.Lock()
	defer passMu.Unlock()
	hash, err := m.passHash(id)
	if err != nil || hash == "" || req.Password == "" {
		writeJSON(w, http.StatusForbidden, map[string]string{"error": "hapus akun memerlukan password akun tersebut"})
		return false
	}
	return checkPassword(w, id, hash, req.Password)
}
