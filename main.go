package main

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"database/sql"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/skip2/go-qrcode"
	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/appstate"
	"go.mau.fi/whatsmeow/proto/waCompanionReg"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/proto/waSyncAction"
	"go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/store/sqlstore"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	waLog "go.mau.fi/whatsmeow/util/log"
	"google.golang.org/protobuf/proto"
	_ "modernc.org/sqlite"
)

const (
	maxBodyBytes           = 64 << 10 // 64 KB
	webhookQueueCap        = 100
	webhookWorkers         = 2
	internalWebhookCap     = 50
	watchdogEvery          = 30 * time.Second
	watchdogAfter          = 2 * time.Minute
	defaultHistoryTTLHours = 168 // 7x24 jam
	historyPruneEvery      = 1 * time.Hour
	defaultMaxAccounts     = 5
	sessionCookieName      = "wa_session"
	sessionCookieTTL       = 30 * 24 * time.Hour
)

var (
	nonDigits     = regexp.MustCompile(`\D`)
	validAcctIDRe = regexp.MustCompile(`^[a-zA-Z0-9_-]{2,32}$`)
)

type ctxKey string

const (
	ctxAuthKey ctxKey = "authInfo"
)

type AuthInfo struct {
	IsMaster  bool
	AccountID string // resolved account id (empty only if master hits /accounts)
}

type webhookJob struct {
	url     string
	payload WebhookPayload
}

type GroupFilterConfig struct {
	Mode   string   `json:"mode"`
	Groups []string `json:"groups"`
}

type StoredMessage struct {
	AccountID  string `json:"account_id"`
	ID         string `json:"id"`
	Chat       string `json:"chat"`
	Sender     string `json:"sender"`
	SenderName string `json:"sender_name"`
	FromMe     bool   `json:"from_me"`
	IsGroup    bool   `json:"is_group"`
	Text       string `json:"text"`
	Timestamp  int64  `json:"timestamp"`
}

type WebhookPayload struct {
	AccountID  string `json:"account_id"`
	AccountJID string `json:"account_jid"`
	ID         string `json:"id"`
	From       string `json:"from"`
	Chat       string `json:"chat"`
	SenderName string `json:"sender_name"`
	IsGroup    bool   `json:"is_group"`
	Text       string `json:"text"`
	Timestamp  string `json:"timestamp"`
}

type AccountRecord struct {
	ID              string
	Label           string
	TokenHash       string
	JID             string
	DeviceName      string
	DevicePlatform  string
	WebhookURL      string
	WebhookInternal bool
	GroupMode       string
	AllowedGroups   []string
	CreatedAt       int64
}

type Manager struct {
	appCtx         context.Context
	masterKey      string
	cookieSecret   []byte
	maxAccounts    int
	defaultDevName string
	defaultDevPlat string
	container      *sqlstore.Container
	metaDB         *sql.DB
	msgDB          *sql.DB
	historyTTL     time.Duration
	httpClient     *http.Client
	mu             sync.RWMutex
	sessions       map[string]*AccountSession
	tokenToAccount map[string]string // sha256(token) -> account_id
	webhookCh      chan webhookJob
	webhookStarted bool
}

type AccountSession struct {
	mgr                    *Manager
	initMu                 sync.Mutex
	mu                     sync.RWMutex
	id                     string
	label                  string
	tokenHash              string
	jidStr                 string
	deviceName             string
	devicePlatform         string
	pairClient             whatsmeow.PairClientType
	client                 *whatsmeow.Client
	status                 string
	qrBase64               string
	pairCode               string
	lastError              string
	webhookURL             string
	internalWebhookEnabled bool
	internalWebhookBuf     []WebhookPayload
	groupListenMode        string
	allowedGroups          map[string]struct{}
	restartingQR           bool
	permanentDisconnect    bool
	downSince              time.Time
	stopCh                 chan struct{}
	stopOnce               sync.Once
}

func resolveDevicePlatform(raw string) (waCompanionReg.DeviceProps_PlatformType, whatsmeow.PairClientType, string) {
	p := strings.ToUpper(strings.TrimSpace(raw))
	switch p {
	case "DESKTOP":
		return waCompanionReg.DeviceProps_DESKTOP, whatsmeow.PairClientElectron, "DESKTOP"
	case "FIREFOX":
		return waCompanionReg.DeviceProps_FIREFOX, whatsmeow.PairClientFirefox, "FIREFOX"
	case "SAFARI":
		return waCompanionReg.DeviceProps_SAFARI, whatsmeow.PairClientSafari, "SAFARI"
	case "EDGE":
		return waCompanionReg.DeviceProps_EDGE, whatsmeow.PairClientEdge, "EDGE"
	case "OPERA":
		return waCompanionReg.DeviceProps_OPERA, whatsmeow.PairClientOpera, "OPERA"
	case "IPAD":
		return waCompanionReg.DeviceProps_IPAD, whatsmeow.PairClientSafari, "IPAD"
	case "ANDROID_TABLET":
		return waCompanionReg.DeviceProps_ANDROID_TABLET, whatsmeow.PairClientAndroid, "ANDROID_TABLET"
	default:
		return waCompanionReg.DeviceProps_CHROME, whatsmeow.PairClientChrome, "CHROME"
	}
}

func hashToken(token string) string {
	sum := sha256.Sum256([]byte(token))
	return hex.EncodeToString(sum[:])
}

func generateToken(prefix string, nbytes int) string {
	b := make([]byte, nbytes)
	_, _ = rand.Read(b)
	return prefix + hex.EncodeToString(b)
}

func defaultDBPath() string {
	if fi, err := os.Stat("/data"); err == nil && fi.IsDir() {
		return "/data/session.db"
	}
	return "./session.db"
}

func envOr(k, fallback string) string {
	if v := strings.TrimSpace(os.Getenv(k)); v != "" {
		return v
	}
	return fallback
}

func normalizePhone(raw string) string {
	digits := nonDigits.ReplaceAllString(raw, "")
	if strings.HasPrefix(digits, "0") {
		digits = "62" + digits[1:]
	}
	return digits
}

func normalizeGroupList(raw []string) []string {
	seen := make(map[string]struct{}, len(raw))
	out := make([]string, 0, len(raw))
	for _, item := range raw {
		s := strings.TrimSpace(item)
		if s == "" {
			continue
		}
		if !strings.Contains(s, "@") {
			s += "@g.us"
		}
		if _, ok := seen[s]; ok {
			continue
		}
		seen[s] = struct{}{}
		out = append(out, s)
	}
	return out
}

func makeGroupSet(groups []string) map[string]struct{} {
	m := make(map[string]struct{}, len(groups))
	for _, g := range groups {
		m[g] = struct{}{}
	}
	return m
}

func parseGroupEnv(envVal string) (string, []string, bool) {
	e := strings.TrimSpace(envVal)
	if e == "" {
		return "", nil, false
	}
	switch strings.ToLower(e) {
	case "all":
		return "all", nil, true
	case "none":
		return "none", nil, true
	default:
		return "allowlist", normalizeGroupList(strings.Split(e, ",")), true
	}
}

func parseBoolEnv(raw string) (bool, bool) {
	v := strings.ToLower(strings.TrimSpace(raw))
	if v == "" {
		return false, false
	}
	return v == "1" || v == "true" || v == "on" || v == "yes", true
}

func main() {
	masterKey := strings.TrimSpace(os.Getenv("MASTER_API_KEY"))
	if masterKey == "" {
		masterKey = strings.TrimSpace(os.Getenv("API_KEY"))
	}
	if masterKey == "" {
		log.Fatal("MASTER_API_KEY atau API_KEY wajib diisi di environment variable sebelum server dijalankan")
	}

	port := envOr("PORT", "8080")
	dbPath := envOr("DB_PATH", defaultDBPath())
	dataDir := filepath.Dir(dbPath)
	if dbPath == "/data/session.db" {
		if _, err := os.Stat("/data"); err != nil {
			log.Println("PERINGATAN: folder /data tidak ditemukan — sesi dapat hilang saat redeploy")
		}
	} else if !strings.HasPrefix(dbPath, "/data/") && os.Getenv("RAILWAY_ENVIRONMENT") != "" {
		log.Printf("PERINGATAN: DB_PATH=%s berada di luar /data — pastikan mengarah ke Railway Volume", dbPath)
	}
	if err := os.MkdirAll(dataDir, 0o755); err != nil {
		log.Fatalf("gagal membuat folder DB (%s): %v", dataDir, err)
	}

	maxAccounts := defaultMaxAccounts
	if rawMax := strings.TrimSpace(os.Getenv("MAX_ACCOUNTS")); rawMax != "" {
		if n, err := strconv.Atoi(rawMax); err == nil && n > 0 {
			maxAccounts = n
		}
	}

	deviceName := envOr("DEVICE_NAME", "Chrome (Linux)")
	devicePlatEnum, _, devicePlatName := resolveDevicePlatform(os.Getenv("DEVICE_PLATFORM"))
	store.SetOSInfo(deviceName, [3]uint32{1, 0, 0})
	store.DeviceProps.PlatformType = devicePlatEnum.Enum()
	log.Printf("Default identitas perangkat: %q (platform: %s)", deviceName, devicePlatName)

	// Open whatsmeow single SQLite container
	dsn := fmt.Sprintf("file:%s?_pragma=foreign_keys(1)&_pragma=busy_timeout(10000)&_pragma=journal_mode(WAL)", dbPath)
	dbLog := waLog.Stdout("DB", "WARN", true)
	container, err := sqlstore.New(context.Background(), "sqlite", dsn, dbLog)
	if err != nil {
		log.Fatalf("gagal membuka sqlite sesi: %v", err)
	}

	// Open account registry DB (meta.db)
	metaDBPath := filepath.Join(dataDir, "meta.db")
	metaDB, err := openMetaDB(metaDBPath)
	if err != nil {
		log.Fatalf("gagal membuka meta.db: %v", err)
	}
	defer metaDB.Close()

	// Open optional 7x24h text message history DB (messages.db)
	historyTTLHours := defaultHistoryTTLHours
	if rawTTL := strings.TrimSpace(os.Getenv("HISTORY_TTL_HOURS")); rawTTL != "" {
		if n, err := strconv.Atoi(rawTTL); err == nil && n >= 0 {
			historyTTLHours = n
		} else {
			log.Printf("HISTORY_TTL_HOURS=%q tidak valid, memakai default %d jam", rawTTL, defaultHistoryTTLHours)
		}
	}
	var msgDB *sql.DB
	historyTTL := time.Duration(historyTTLHours) * time.Hour
	if historyTTL > 0 {
		msgDBPath := filepath.Join(dataDir, "messages.db")
		msgDB, err = openHistoryDB(msgDBPath)
		if err != nil {
			log.Printf("PERINGATAN: gagal membuka messages.db (%v); riwayat teks dinonaktifkan", err)
		} else {
			defer msgDB.Close()
			log.Printf("Riwayat teks aktif: %d jam (%s)", historyTTLHours, msgDBPath)
		}
	} else {
		log.Println("Riwayat teks nonaktif (HISTORY_TTL_HOURS=0)")
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	secretSum := sha256.Sum256([]byte("wa-session-cookie-v1:" + masterKey))
	mgr := &Manager{
		appCtx:         ctx,
		masterKey:      masterKey,
		cookieSecret:   secretSum[:],
		maxAccounts:    maxAccounts,
		defaultDevName: deviceName,
		defaultDevPlat: devicePlatName,
		container:      container,
		metaDB:         metaDB,
		msgDB:          msgDB,
		historyTTL:     historyTTL,
		httpClient:     &http.Client{Timeout: 10 * time.Second},
		sessions:       make(map[string]*AccountSession),
		tokenToAccount: make(map[string]string),
	}

	if err := mgr.loadOrMigrateAccounts(dataDir); err != nil {
		log.Fatalf("gagal memuat daftar akun: %v", err)
	}

	if msgDB != nil && historyTTL > 0 {
		mgr.pruneMessages()
		go mgr.historyPruneLoop(ctx)
	}

	// Start all loaded accounts with small stagger to avoid connection burst
	mgr.mu.RLock()
	ids := make([]string, 0, len(mgr.sessions))
	for id := range mgr.sessions {
		ids = append(ids, id)
	}
	mgr.mu.RUnlock()
	sort.Strings(ids)
	for i, id := range ids {
		sess := mgr.getSession(id)
		if sess == nil {
			continue
		}
		if sess.webhookURL != "" {
			mgr.ensureWebhookWorkers()
		}
		if i > 0 {
			time.Sleep(400 * time.Millisecond)
		}
		if err := sess.initClient(ctx); err != nil {
			log.Printf("[%s] gagal inisialisasi whatsmeow: %v", id, err)
		}
		go sess.watchdogLoop(ctx)
	}

	mux := http.NewServeMux()
	// Public UI & auth routes (in-page login, zero browser Basic Auth popup)
	mux.HandleFunc("/", mgr.handleUI)
	mux.HandleFunc("/doc", mgr.handleDoc)
	mux.HandleFunc("/auth/login", mgr.handleAuthLogin)
	mux.HandleFunc("/auth/logout", mgr.handleAuthLogout)
	mux.HandleFunc("/auth/check", mgr.handleAuthCheck)

	// Protected API routes
	api := http.NewServeMux()
	api.HandleFunc("/accounts", mgr.handleAccounts)
	api.HandleFunc("/accounts/token", mgr.handleAccountTokenRotate)
	api.HandleFunc("/status", mgr.handleStatus)
	api.HandleFunc("/pair", mgr.handlePair)
	api.HandleFunc("/webhook", mgr.handleWebhook)
	api.HandleFunc("/webhook/internal", mgr.handleInternalWebhook)
	api.HandleFunc("/webhook/internal/toggle", mgr.handleInternalWebhookToggle)
	api.HandleFunc("/settings/groups", mgr.handleGroupSettings)
	api.HandleFunc("/groups", mgr.handleGroups)
	api.HandleFunc("/messages", mgr.handleMessages)
	api.HandleFunc("/send", mgr.handleSend)
	api.HandleFunc("/delete/everyone", mgr.handleDeleteEveryone)
	api.HandleFunc("/delete/me", mgr.handleDeleteMe)
	api.HandleFunc("/logout", mgr.handleLogout)

	protected := mgr.authMiddleware(api)
	for _, p := range []string{
		"/accounts", "/accounts/token", "/status", "/pair",
		"/webhook", "/webhook/internal", "/webhook/internal/toggle",
		"/settings/groups", "/groups", "/messages",
		"/send", "/delete/everyone", "/delete/me", "/logout",
	} {
		mux.Handle(p, protected)
	}

	srv := &http.Server{
		Addr:              "0.0.0.0:" + port,
		Handler:           securityHeaders(mux),
		IdleTimeout:       120 * time.Second,
		ReadTimeout:       30 * time.Second,
		ReadHeaderTimeout: 10 * time.Second,
	}

	go func() {
		sigCh := make(chan os.Signal, 1)
		signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
		<-sigCh
		log.Println("Menerima sinyal shutdown, menutup koneksi WA & HTTP...")
		cancel()
		mgr.disconnectAll()
		shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer shutdownCancel()
		_ = srv.Shutdown(shutdownCtx)
	}()

	log.Printf("WA Gateway Multi-Account berjalan di http://0.0.0.0:%s (akun aktif: %d/%d)", port, len(ids), maxAccounts)
	if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		log.Fatalf("HTTP server error: %v", err)
	}
}

// ---------- Persistence: meta.db & messages.db ----------

func openMetaDB(path string) (*sql.DB, error) {
	dsn := fmt.Sprintf("file:%s?_pragma=busy_timeout(5000)&_pragma=journal_mode(WAL)", path)
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	schema := `
CREATE TABLE IF NOT EXISTS accounts (
	id TEXT PRIMARY KEY,
	label TEXT NOT NULL DEFAULT '',
	token_hash TEXT NOT NULL DEFAULT '',
	jid TEXT NOT NULL DEFAULT '',
	device_name TEXT NOT NULL DEFAULT '',
	device_platform TEXT NOT NULL DEFAULT '',
	webhook_url TEXT NOT NULL DEFAULT '',
	webhook_internal INTEGER NOT NULL DEFAULT 0,
	group_mode TEXT NOT NULL DEFAULT 'all',
	allowed_groups TEXT NOT NULL DEFAULT '[]',
	created_at INTEGER NOT NULL
);
`
	if _, err := db.Exec(schema); err != nil {
		_ = db.Close()
		return nil, err
	}
	return db, nil
}

func (m *Manager) upsertAccount(rec AccountRecord) error {
	groupsJSON, _ := json.Marshal(normalizeGroupList(rec.AllowedGroups))
	internalInt := 0
	if rec.WebhookInternal {
		internalInt = 1
	}
	_, err := m.metaDB.Exec(`
INSERT INTO accounts (id, label, token_hash, jid, device_name, device_platform, webhook_url, webhook_internal, group_mode, allowed_groups, created_at)
VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
ON CONFLICT(id) DO UPDATE SET
	label=excluded.label,
	token_hash=excluded.token_hash,
	jid=excluded.jid,
	device_name=excluded.device_name,
	device_platform=excluded.device_platform,
	webhook_url=excluded.webhook_url,
	webhook_internal=excluded.webhook_internal,
	group_mode=excluded.group_mode,
	allowed_groups=excluded.allowed_groups
`, rec.ID, rec.Label, rec.TokenHash, rec.JID, rec.DeviceName, rec.DevicePlatform,
		rec.WebhookURL, internalInt, rec.GroupMode, string(groupsJSON), rec.CreatedAt)
	return err
}

func (m *Manager) loadOrMigrateAccounts(dataDir string) error {
	rows, err := m.metaDB.Query(`SELECT id, label, token_hash, jid, device_name, device_platform, webhook_url, webhook_internal, group_mode, allowed_groups, created_at FROM accounts ORDER BY created_at ASC`)
	if err != nil {
		return err
	}
	defer rows.Close()

	var loaded []AccountRecord
	for rows.Next() {
		var r AccountRecord
		var internalInt int
		var groupsJSON string
		if err := rows.Scan(&r.ID, &r.Label, &r.TokenHash, &r.JID, &r.DeviceName, &r.DevicePlatform, &r.WebhookURL, &internalInt, &r.GroupMode, &groupsJSON, &r.CreatedAt); err != nil {
			return err
		}
		r.WebhookInternal = internalInt != 0
		_ = json.Unmarshal([]byte(groupsJSON), &r.AllowedGroups)
		if r.GroupMode != "all" && r.GroupMode != "allowlist" && r.GroupMode != "none" {
			r.GroupMode = "all"
		}
		loaded = append(loaded, r)
	}

	// Automatic legacy single-account migration
	if len(loaded) == 0 {
		rec := AccountRecord{
			ID:             "default",
			Label:          "Akun Utama",
			DeviceName:     m.defaultDevName,
			DevicePlatform: m.defaultDevPlat,
			GroupMode:      "all",
			AllowedGroups:  []string{},
			CreatedAt:      time.Now().Unix(),
		}
		if devs, err := m.container.GetAllDevices(context.Background()); err == nil && len(devs) > 0 && devs[0].ID != nil {
			rec.JID = devs[0].ID.ToNonAD().String()
			log.Printf("Migrasi otomatis sesi lama ke akun 'default' (%s)", rec.JID)
		}
		if b, err := os.ReadFile(filepath.Join(dataDir, "webhook.txt")); err == nil {
			rec.WebhookURL = strings.TrimSpace(string(b))
		}
		if b, err := os.ReadFile(filepath.Join(dataDir, "webhook_internal.txt")); err == nil {
			s := strings.ToLower(strings.TrimSpace(string(b)))
			rec.WebhookInternal = s == "1" || s == "true" || s == "on"
		}
		if b, err := os.ReadFile(filepath.Join(dataDir, "group_filter.json")); err == nil {
			var cfg GroupFilterConfig
			if json.Unmarshal(b, &cfg) == nil {
				if cfg.Mode == "all" || cfg.Mode == "allowlist" || cfg.Mode == "none" {
					rec.GroupMode = cfg.Mode
				}
				rec.AllowedGroups = normalizeGroupList(cfg.Groups)
			}
		}
		if err := m.upsertAccount(rec); err != nil {
			return err
		}
		loaded = append(loaded, rec)
	}

	// Env overrides apply to "default" account if set (preserves Railway variable behavior)
	envWebhook := strings.TrimSpace(os.Getenv("WEBHOOK_URL"))
	envInternal, hasEnvInternal := parseBoolEnv(os.Getenv("WEBHOOK_INTERNAL"))
	envGrpMode, envGrpList, hasEnvGrp := parseGroupEnv(os.Getenv("ALLOWED_GROUPS"))

	for _, rec := range loaded {
		if rec.ID == "default" {
			if envWebhook != "" {
				rec.WebhookURL = envWebhook
			}
			if hasEnvInternal {
				rec.WebhookInternal = envInternal
			}
			if hasEnvGrp {
				rec.GroupMode = envGrpMode
				rec.AllowedGroups = envGrpList
			}
		}
		if rec.DeviceName == "" {
			rec.DeviceName = m.defaultDevName
		}
		if rec.DevicePlatform == "" {
			rec.DevicePlatform = m.defaultDevPlat
		}
		_, pairCli, platName := resolveDevicePlatform(rec.DevicePlatform)
		sess := &AccountSession{
			mgr:                    m,
			id:                     rec.ID,
			label:                  rec.Label,
			tokenHash:              rec.TokenHash,
			jidStr:                 rec.JID,
			deviceName:             rec.DeviceName,
			devicePlatform:         platName,
			pairClient:             pairCli,
			status:                 "initializing",
			webhookURL:             rec.WebhookURL,
			internalWebhookEnabled: rec.WebhookInternal,
			groupListenMode:        rec.GroupMode,
			allowedGroups:          makeGroupSet(normalizeGroupList(rec.AllowedGroups)),
			stopCh:                 make(chan struct{}),
		}
		m.sessions[rec.ID] = sess
		if rec.TokenHash != "" {
			m.tokenToAccount[rec.TokenHash] = rec.ID
		}
	}
	return nil
}

func (s *AccountSession) persist() {
	s.mu.RLock()
	groups := make([]string, 0, len(s.allowedGroups))
	for g := range s.allowedGroups {
		groups = append(groups, g)
	}
	rec := AccountRecord{
		ID:              s.id,
		Label:           s.label,
		TokenHash:       s.tokenHash,
		JID:             s.jidStr,
		DeviceName:      s.deviceName,
		DevicePlatform:  s.devicePlatform,
		WebhookURL:      s.webhookURL,
		WebhookInternal: s.internalWebhookEnabled,
		GroupMode:       s.groupListenMode,
		AllowedGroups:   groups,
		CreatedAt:       time.Now().Unix(),
	}
	s.mu.RUnlock()
	if err := s.mgr.upsertAccount(rec); err != nil {
		log.Printf("[%s] gagal menyimpan metadata akun: %v", s.id, err)
	}
}

func openHistoryDB(path string) (*sql.DB, error) {
	dsn := fmt.Sprintf("file:%s?_pragma=busy_timeout(5000)&_pragma=journal_mode(WAL)", path)
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	schema := `
CREATE TABLE IF NOT EXISTS messages (
	id TEXT NOT NULL,
	account_id TEXT NOT NULL DEFAULT 'default',
	chat TEXT NOT NULL,
	sender TEXT NOT NULL,
	sender_name TEXT NOT NULL DEFAULT '',
	from_me INTEGER NOT NULL DEFAULT 0,
	is_group INTEGER NOT NULL DEFAULT 0,
	text TEXT NOT NULL,
	ts INTEGER NOT NULL,
	PRIMARY KEY (account_id, id)
);
CREATE INDEX IF NOT EXISTS idx_messages_ts ON messages(ts);
`
	if _, err := db.Exec(schema); err != nil {
		_ = db.Close()
		return nil, err
	}
	// Safe migration for older single-account messages.db without account_id column
	var hasAcctCol bool
	rows, err := db.Query(`PRAGMA table_info(messages)`)
	if err == nil {
		for rows.Next() {
			var cid int
			var name, ctype string
			var notnull int
			var dflt sql.NullString
			var pk int
			if rows.Scan(&cid, &name, &ctype, &notnull, &dflt, &pk) == nil && name == "account_id" {
				hasAcctCol = true
			}
		}
		rows.Close()
	}
	if !hasAcctCol {
		if _, err := db.Exec(`ALTER TABLE messages ADD COLUMN account_id TEXT NOT NULL DEFAULT 'default'`); err != nil {
			_ = db.Close()
			return nil, fmt.Errorf("migrasi kolom account_id gagal: %w", err)
		}
	}
	if _, err := db.Exec(`CREATE INDEX IF NOT EXISTS idx_messages_acct_chat_ts ON messages(account_id, chat, ts);
		CREATE INDEX IF NOT EXISTS idx_messages_acct_ts ON messages(account_id, ts);
		CREATE INDEX IF NOT EXISTS idx_messages_ts ON messages(ts)`); err != nil {
		_ = db.Close()
		return nil, err
	}
	return db, nil
}

func (m *Manager) saveMessage(msg StoredMessage) {
	if m.msgDB == nil || msg.ID == "" || msg.Text == "" {
		return
	}
	if msg.AccountID == "" {
		msg.AccountID = "default"
	}
	fromMeInt := 0
	if msg.FromMe {
		fromMeInt = 1
	}
	isGroupInt := 0
	if msg.IsGroup {
		isGroupInt = 1
	}
	_, err := m.msgDB.Exec(
		`INSERT OR REPLACE INTO messages (account_id, id, chat, sender, sender_name, from_me, is_group, text, ts) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		msg.AccountID, msg.ID, msg.Chat, msg.Sender, msg.SenderName, fromMeInt, isGroupInt, msg.Text, msg.Timestamp,
	)
	if err != nil {
		log.Printf("[%s] gagal menyimpan riwayat pesan %s: %v", msg.AccountID, msg.ID, err)
	}
}

func (m *Manager) getMessage(accountID, id string) (StoredMessage, bool) {
	var msg StoredMessage
	if m.msgDB == nil || id == "" {
		return msg, false
	}
	var fromMeInt, isGroupInt int
	err := m.msgDB.QueryRow(
		`SELECT account_id, id, chat, sender, sender_name, from_me, is_group, text, ts FROM messages WHERE account_id = ? AND id = ?`,
		accountID, id,
	).Scan(&msg.AccountID, &msg.ID, &msg.Chat, &msg.Sender, &msg.SenderName, &fromMeInt, &isGroupInt, &msg.Text, &msg.Timestamp)
	if err != nil {
		return msg, false
	}
	msg.FromMe = fromMeInt != 0
	msg.IsGroup = isGroupInt != 0
	return msg, true
}

func (m *Manager) pruneMessages() {
	if m.msgDB == nil || m.historyTTL <= 0 {
		return
	}
	cutoff := time.Now().Add(-m.historyTTL).Unix()
	if _, err := m.msgDB.Exec(`DELETE FROM messages WHERE ts < ?`, cutoff); err != nil {
		log.Printf("gagal membersihkan riwayat lama: %v", err)
	}
}

func (m *Manager) historyPruneLoop(ctx context.Context) {
	ticker := time.NewTicker(historyPruneEvery)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			m.pruneMessages()
		}
	}
}

// ---------- Auth (In-Page Cookie, Bearer, Legacy Basic — NO browser popup) ----------

func (m *Manager) signCookie(role, acctID string) string {
	exp := time.Now().Add(sessionCookieTTL).Unix()
	data := fmt.Sprintf("%s|%s|%d", role, acctID, exp)
	mac := hmac.New(sha256.New, m.cookieSecret)
	mac.Write([]byte(data))
	sig := hex.EncodeToString(mac.Sum(nil))
	return base64.RawURLEncoding.EncodeToString([]byte(data + "|" + sig))
}

func (m *Manager) verifyCookie(val string) (AuthInfo, bool) {
	raw, err := base64.RawURLEncoding.DecodeString(val)
	if err != nil {
		return AuthInfo{}, false
	}
	parts := strings.Split(string(raw), "|")
	if len(parts) != 4 {
		return AuthInfo{}, false
	}
	role, acctID, expStr, sig := parts[0], parts[1], parts[2], parts[3]
	exp, err := strconv.ParseInt(expStr, 10, 64)
	if err != nil || time.Now().Unix() > exp {
		return AuthInfo{}, false
	}
	data := role + "|" + acctID + "|" + expStr
	mac := hmac.New(sha256.New, m.cookieSecret)
	mac.Write([]byte(data))
	expected := hex.EncodeToString(mac.Sum(nil))
	if subtle.ConstantTimeCompare([]byte(sig), []byte(expected)) != 1 {
		return AuthInfo{}, false
	}
	if role == "master" {
		return AuthInfo{IsMaster: true}, true
	}
	if role == "account" && acctID != "" && m.getSession(acctID) != nil {
		return AuthInfo{IsMaster: false, AccountID: acctID}, true
	}
	return AuthInfo{}, false
}

func (m *Manager) resolveToken(key string) (AuthInfo, bool) {
	if key == "" {
		return AuthInfo{}, false
	}
	if subtle.ConstantTimeCompare([]byte(key), []byte(m.masterKey)) == 1 {
		return AuthInfo{IsMaster: true}, true
	}
	h := hashToken(key)
	m.mu.RLock()
	acctID, ok := m.tokenToAccount[h]
	m.mu.RUnlock()
	if ok && m.getSession(acctID) != nil {
		return AuthInfo{IsMaster: false, AccountID: acctID}, true
	}
	return AuthInfo{}, false
}

func (m *Manager) authenticateRequest(r *http.Request) (AuthInfo, bool) {
	// 1. Authorization: Bearer <token>
	if ah := r.Header.Get("Authorization"); strings.HasPrefix(strings.ToLower(ah), "bearer ") {
		tok := strings.TrimSpace(ah[7:])
		if info, ok := m.resolveToken(tok); ok {
			return info, true
		}
	}
	// 2. Session cookie (from in-page login, no popup!)
	if c, err := r.Cookie(sessionCookieName); err == nil && c.Value != "" {
		if info, ok := m.verifyCookie(c.Value); ok {
			return info, true
		}
	}
	// 3. Legacy HTTP Basic Auth password (compatibility for existing curl/scripts)
	if _, pass, ok := r.BasicAuth(); ok && pass != "" {
		if info, valid := m.resolveToken(pass); valid {
			return info, true
		}
	}
	return AuthInfo{}, false
}

func (m *Manager) isRequestSecure(r *http.Request) bool {
	if r.TLS != nil {
		return true
	}
	return strings.EqualFold(r.Header.Get("X-Forwarded-Proto"), "https")
}

func (m *Manager) handleAuthLogin(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "gunakan POST"})
		return
	}
	r.Body = http.MaxBytesReader(w, r.Body, maxBodyBytes)
	var req struct {
		Key string `json:"key"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "JSON tidak valid"})
		return
	}
	info, ok := m.resolveToken(strings.TrimSpace(req.Key))
	if !ok {
		writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "API Key / token tidak valid"})
		return
	}
	role := "account"
	if info.IsMaster {
		role = "master"
	}
	http.SetCookie(w, &http.Cookie{
		Name:     sessionCookieName,
		Value:    m.signCookie(role, info.AccountID),
		Path:     "/",
		HttpOnly: true,
		SameSite: http.SameSiteLaxMode,
		Secure:   m.isRequestSecure(r),
		MaxAge:   int(sessionCookieTTL / time.Second),
	})
	writeJSON(w, http.StatusOK, map[string]interface{}{
		"ok":         true,
		"is_master":  info.IsMaster,
		"account_id": info.AccountID,
	})
}

func (m *Manager) handleAuthLogout(w http.ResponseWriter, r *http.Request) {
	http.SetCookie(w, &http.Cookie{
		Name:     sessionCookieName,
		Value:    "",
		Path:     "/",
		HttpOnly: true,
		SameSite: http.SameSiteLaxMode,
		Secure:   m.isRequestSecure(r),
		MaxAge:   -1,
	})
	writeJSON(w, http.StatusOK, map[string]bool{"ok": true})
}

func (m *Manager) handleAuthCheck(w http.ResponseWriter, r *http.Request) {
	info, ok := m.authenticateRequest(r)
	if !ok {
		writeJSON(w, http.StatusOK, map[string]interface{}{"authenticated": false})
		return
	}
	writeJSON(w, http.StatusOK, map[string]interface{}{
		"authenticated": true,
		"is_master":     info.IsMaster,
		"account_id":    info.AccountID,
	})
}

func (m *Manager) authMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		info, ok := m.authenticateRequest(r)
		if !ok {
			// Deliberately NO WWW-Authenticate header so browsers never show a native popup
			writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "unauthorized"})
			return
		}
		if r.Method == http.MethodPost {
			ct := strings.ToLower(r.Header.Get("Content-Type"))
			if !strings.HasPrefix(ct, "application/json") {
				writeJSON(w, http.StatusUnsupportedMediaType, map[string]string{
					"error": "Content-Type wajib application/json",
				})
				return
			}
		}
		if !info.IsMaster {
			// Account token is locked to its own account
		} else {
			acct := strings.TrimSpace(r.Header.Get("X-Account-ID"))
			if acct == "" {
				acct = strings.TrimSpace(r.URL.Query().Get("account_id"))
			}
			info.AccountID = acct
		}
		ctx := context.WithValue(r.Context(), ctxAuthKey, info)
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}

func securityHeaders(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		h := w.Header()
		h.Set("X-Content-Type-Options", "nosniff")
		h.Set("X-Frame-Options", "DENY")
		h.Set("Referrer-Policy", "no-referrer")
		h.Set("Cache-Control", "no-store")
		next.ServeHTTP(w, r)
	})
}

func getAuth(r *http.Request) AuthInfo {
	if v, ok := r.Context().Value(ctxAuthKey).(AuthInfo); ok {
		return v
	}
	return AuthInfo{}
}

func (m *Manager) getSession(id string) *AccountSession {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.sessions[id]
}

func (m *Manager) resolveSession(r *http.Request) (*AccountSession, error) {
	info := getAuth(r)
	if !info.IsMaster {
		sess := m.getSession(info.AccountID)
		if sess == nil {
			return nil, fmt.Errorf("akun %q tidak ditemukan", info.AccountID)
		}
		return sess, nil
	}
	id := info.AccountID
	if id == "" {
		if s := m.getSession("default"); s != nil {
			return s, nil
		}
		// Pilih ID terkecil agar hasilnya konsisten (urutan map acak).
		m.mu.RLock()
		defer m.mu.RUnlock()
		var first *AccountSession
		firstID := ""
		for sid, candidate := range m.sessions {
			if first == nil || sid < firstID {
				first, firstID = candidate, sid
			}
		}
		if first != nil {
			return first, nil
		}
		return nil, fmt.Errorf("belum ada akun terdaftar")
	}
	sess := m.getSession(id)
	if sess == nil {
		return nil, fmt.Errorf("akun %q tidak ditemukan", id)
	}
	return sess, nil
}

// ---------- Webhook Worker Pool (Shared, Lazy) ----------

func (m *Manager) ensureWebhookWorkers() {
	m.mu.Lock()
	if m.webhookStarted {
		m.mu.Unlock()
		return
	}
	m.webhookCh = make(chan webhookJob, webhookQueueCap)
	m.webhookStarted = true
	ctx := m.appCtx
	m.mu.Unlock()
	for i := 0; i < webhookWorkers; i++ {
		go m.webhookWorker(ctx)
	}
}

func (m *Manager) webhookWorker(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case job := <-m.webhookCh:
			m.deliverWebhook(job.url, job.payload)
		}
	}
}

func (m *Manager) deliverWebhook(url string, payload WebhookPayload) {
	body, err := json.Marshal(payload)
	if err != nil {
		return
	}
	delays := []time.Duration{0, 2 * time.Second, 5 * time.Second}
	var lastErr error
	for attempt, d := range delays {
		if d > 0 {
			time.Sleep(d)
		}
		req, err := http.NewRequest(http.MethodPost, url, bytes.NewReader(body))
		if err != nil {
			log.Printf("[%s] webhook request error: %v", payload.AccountID, err)
			return
		}
		req.Header.Set("Content-Type", "application/json")
		resp, err := m.httpClient.Do(req)
		if err != nil {
			lastErr = err
			log.Printf("[%s] webhook percobaan %d gagal (%s): %v", payload.AccountID, attempt+1, payload.ID, err)
			continue
		}
		// Kuras body (dibatasi) agar koneksi bisa dipakai ulang.
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 64<<10))
		_ = resp.Body.Close()
		if resp.StatusCode >= 200 && resp.StatusCode < 300 {
			return
		}
		lastErr = fmt.Errorf("HTTP %d", resp.StatusCode)
		log.Printf("[%s] webhook percobaan %d status non-2xx (%s): %d", payload.AccountID, attempt+1, payload.ID, resp.StatusCode)
	}
	log.Printf("[%s] webhook gagal permanen (%s): %v", payload.AccountID, payload.ID, lastErr)
}

func (m *Manager) disconnectAll() {
	m.mu.RLock()
	list := make([]*AccountSession, 0, len(m.sessions))
	for _, s := range m.sessions {
		list = append(list, s)
	}
	m.mu.RUnlock()
	for _, s := range list {
		s.stopOnce.Do(func() { close(s.stopCh) })
		s.mu.RLock()
		cli := s.client
		s.mu.RUnlock()
		if cli != nil {
			cli.Disconnect()
		}
	}
}

// ---------- AccountSession Lifecycle ----------

func (s *AccountSession) currentJID() string {
	s.mu.RLock()
	cli := s.client
	saved := s.jidStr
	s.mu.RUnlock()
	if cli != nil && cli.Store != nil && cli.Store.ID != nil {
		return cli.Store.ID.ToNonAD().String()
	}
	return saved
}

func (s *AccountSession) initClient(ctx context.Context) error {
	return s.initClientMode(ctx, false)
}

func (s *AccountSession) initClientMode(ctx context.Context, fresh bool) error {
	s.initMu.Lock()
	defer s.initMu.Unlock()

	var dev *store.Device
	var err error
	if !fresh {
		s.mu.RLock()
		jidStr := s.jidStr
		s.mu.RUnlock()
		if jidStr != "" {
			if parsed, perr := types.ParseJID(jidStr); perr == nil {
				dev, err = s.mgr.container.GetDevice(ctx, parsed)
				if err != nil {
					return err
				}
			}
		}
	}
	// Always allocate a clean NewDevice when fresh=true or no matching JID exists.
	// NEVER call GetFirstDevice() here because in multi-account mode that can grab another account's session!
	if dev == nil {
		dev = s.mgr.container.NewDevice()
	}

	cliLog := waLog.Stdout("WA:"+s.id, "WARN", true)
	cli := whatsmeow.NewClient(dev, cliLog)
	cli.InitialAutoReconnect = true
	cli.ManualHistorySyncDownload = true
	cli.AddEventHandler(func(raw interface{}) {
		s.handleEventForClient(cli, raw)
	})

	s.mu.Lock()
	old := s.client
	s.client = cli
	s.qrBase64 = ""
	s.pairCode = ""
	s.lastError = ""
	s.permanentDisconnect = false
	s.downSince = time.Time{}
	if cli.Store.ID != nil {
		s.jidStr = cli.Store.ID.ToNonAD().String()
	} else {
		s.jidStr = ""
	}
	s.mu.Unlock()

	if old != nil && old != cli {
		old.RemoveEventHandlers()
		old.Disconnect()
	}

	if cli.Store.ID == nil {
		s.startQRFlow(cli)
		return cli.Connect()
	}

	s.setStatus("connecting")
	if err := cli.Connect(); err != nil {
		s.setError(err.Error())
		return err
	}
	return nil
}

func (s *AccountSession) watchdogLoop(ctx context.Context) {
	ticker := time.NewTicker(watchdogEvery)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-s.stopCh:
			return
		case <-ticker.C:
			s.mu.RLock()
			cli := s.client
			perm := s.permanentDisconnect
			downSince := s.downSince
			s.mu.RUnlock()

			if cli == nil || cli.Store.ID == nil || perm {
				continue
			}
			if cli.IsLoggedIn() {
				if !downSince.IsZero() {
					s.mu.Lock()
					s.downSince = time.Time{}
					s.mu.Unlock()
				}
				continue
			}
			if downSince.IsZero() {
				s.mu.Lock()
				s.downSince = time.Now()
				s.mu.Unlock()
				continue
			}
			if time.Since(downSince) >= watchdogAfter {
				log.Printf("[%s] watchdog: mencoba reconnect ulang...", s.id)
				s.setStatus("reconnecting")
				if err := cli.Connect(); err != nil {
					log.Printf("[%s] watchdog reconnect gagal: %v", s.id, err)
				}
				s.mu.Lock()
				s.downSince = time.Now()
				s.mu.Unlock()
			}
		}
	}
}

func (s *AccountSession) scheduleQRRestart(cli *whatsmeow.Client, delay time.Duration, errMsg string) {
	s.mu.Lock()
	if s.restartingQR || s.client != cli {
		s.mu.Unlock()
		return
	}
	s.restartingQR = true
	if errMsg != "" {
		s.lastError = errMsg
	}
	s.mu.Unlock()

	go func() {
		defer func() {
			s.mu.Lock()
			s.restartingQR = false
			s.mu.Unlock()
		}()
		select {
		case <-s.stopCh:
			return
		case <-s.mgr.appCtx.Done():
			return
		case <-time.After(delay):
		}
		s.mu.RLock()
		stillSame := s.client == cli
		s.mu.RUnlock()
		if !stillSame || cli.Store.ID != nil {
			return
		}
		cli.Disconnect()
		if err := s.initClient(s.mgr.appCtx); err != nil {
			s.setError("gagal restart sesi QR: " + err.Error())
		}
	}()
}

func (s *AccountSession) startQRFlow(cli *whatsmeow.Client) {
	qrChan, err := cli.GetQRChannel(s.mgr.appCtx)
	if err != nil {
		s.setError("gagal membuka channel QR: " + err.Error())
		return
	}
	s.setStatus("awaiting_pair")
	go func() {
		for evt := range qrChan {
			s.mu.RLock()
			stillCurrent := s.client == cli
			s.mu.RUnlock()
			if !stillCurrent {
				return
			}
			switch evt.Event {
			case "code":
				png, err := qrcode.Encode(evt.Code, qrcode.Medium, 256)
				if err != nil {
					s.setError("gagal membuat gambar QR: " + err.Error())
					continue
				}
				s.mu.Lock()
				s.qrBase64 = "data:image/png;base64," + base64.StdEncoding.EncodeToString(png)
				s.status = "awaiting_pair"
				s.lastError = ""
				s.mu.Unlock()
			case "success":
				s.mu.Lock()
				s.qrBase64 = ""
				s.pairCode = ""
				s.lastError = ""
				s.status = "connected"
				if cli.Store.ID != nil {
					s.jidStr = cli.Store.ID.ToNonAD().String()
				}
				s.mu.Unlock()
				s.persist()
			case "timeout":
				s.mu.Lock()
				s.qrBase64 = ""
				s.pairCode = ""
				s.status = "awaiting_pair"
				s.mu.Unlock()
				s.scheduleQRRestart(cli, 2*time.Second, "")
				return
			case whatsmeow.QRChannelEventPasskeyRequest:
				s.setError("WhatsApp meminta konfirmasi passkey saat menautkan perangkat")
			default:
				if evt.Error != nil {
					s.setError(fmt.Sprintf("QR event %s: %v", evt.Event, evt.Error))
				}
			}
		}
	}()
}

func (s *AccountSession) isGroupAllowed(chat types.JID) bool {
	jidStr := chat.ToNonAD().String()
	s.mu.RLock()
	mode := s.groupListenMode
	_, ok := s.allowedGroups[jidStr]
	s.mu.RUnlock()
	switch mode {
	case "none":
		return false
	case "allowlist":
		return ok
	default:
		return true
	}
}

func (s *AccountSession) pushInternalWebhook(payload WebhookPayload) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.internalWebhookEnabled {
		return
	}
	if len(s.internalWebhookBuf) >= internalWebhookCap {
		copy(s.internalWebhookBuf, s.internalWebhookBuf[1:])
		s.internalWebhookBuf[len(s.internalWebhookBuf)-1] = payload
		return
	}
	s.internalWebhookBuf = append(s.internalWebhookBuf, payload)
}

func (s *AccountSession) handleEventForClient(cli *whatsmeow.Client, raw interface{}) {
	s.mu.RLock()
	current := s.client == cli
	s.mu.RUnlock()
	if !current {
		return
	}
	s.handleEvent(raw)
}

func (s *AccountSession) handleEvent(raw interface{}) {
	switch evt := raw.(type) {
	case *events.Connected:
		s.mu.Lock()
		s.status = "connected"
		s.lastError = ""
		s.permanentDisconnect = false
		s.downSince = time.Time{}
		if s.client != nil && s.client.Store.ID != nil {
			s.jidStr = s.client.Store.ID.ToNonAD().String()
		}
		s.mu.Unlock()
		s.persist()
		log.Printf("[%s] WA terhubung: %s", s.id, s.currentJID())

	case *events.PairSuccess:
		s.mu.Lock()
		s.jidStr = evt.ID.ToNonAD().String()
		s.status = "connected"
		s.qrBase64 = ""
		s.pairCode = ""
		s.lastError = ""
		s.mu.Unlock()
		s.persist()

	case *events.Disconnected:
		s.mu.Lock()
		if !s.permanentDisconnect {
			s.status = "reconnecting"
			if s.downSince.IsZero() {
				s.downSince = time.Now()
			}
		}
		s.mu.Unlock()

	case *events.LoggedOut:
		s.mu.Lock()
		s.permanentDisconnect = true
		s.status = "disconnected"
		s.jidStr = ""
		s.lastError = fmt.Sprintf("Akun logged out: %s", evt.Reason.String())
		s.mu.Unlock()
		s.persist()

	case events.PermanentDisconnect:
		s.mu.Lock()
		s.permanentDisconnect = true
		s.status = "disconnected"
		s.lastError = evt.PermanentDisconnectDescription()
		s.mu.Unlock()

	case *events.Message:
		if evt.Info.IsFromMe {
			return
		}
		chatServer := evt.Info.Chat.Server
		if chatServer != types.DefaultUserServer && chatServer != types.GroupServer && chatServer != types.HiddenUserServer {
			return
		}
		if evt.Info.IsGroup && !s.isGroupAllowed(evt.Info.Chat) {
			return
		}

		s.mu.RLock()
		hook := s.webhookURL
		internalOn := s.internalWebhookEnabled
		cli := s.client
		acctJID := s.jidStr
		s.mu.RUnlock()

		hasDB := s.mgr.msgDB != nil
		s.mgr.mu.RLock()
		ch := s.mgr.webhookCh
		s.mgr.mu.RUnlock()
		if !hasDB && !internalOn && (hook == "" || ch == nil) {
			return
		}
		text := extractText(evt.Message)
		if text == "" {
			return
		}

		fromJID := resolvePN(context.Background(), cli, evt.Info.Sender, evt.Info.SenderAlt)
		chatJID := evt.Info.Chat
		if !evt.Info.IsGroup {
			chatAlt := evt.Info.RecipientAlt
			if chatAlt.IsEmpty() {
				chatAlt = evt.Info.SenderAlt
			}
			chatJID = resolvePN(context.Background(), cli, evt.Info.Chat, chatAlt)
		}

		if hasDB {
			s.mgr.saveMessage(StoredMessage{
				AccountID:  s.id,
				ID:         evt.Info.ID,
				Chat:       chatJID.ToNonAD().String(),
				Sender:     fromJID.ToNonAD().String(),
				SenderName: evt.Info.PushName,
				FromMe:     false,
				IsGroup:    evt.Info.IsGroup,
				Text:       text,
				Timestamp:  evt.Info.Timestamp.Unix(),
			})
		}

		if !internalOn && (hook == "" || ch == nil) {
			return
		}
		payload := WebhookPayload{
			AccountID:  s.id,
			AccountJID: acctJID,
			ID:         evt.Info.ID,
			From:       fromJID.ToNonAD().String(),
			Chat:       chatJID.ToNonAD().String(),
			SenderName: evt.Info.PushName,
			IsGroup:    evt.Info.IsGroup,
			Text:       text,
			Timestamp:  evt.Info.Timestamp.UTC().Format(time.RFC3339),
		}
		if internalOn {
			s.pushInternalWebhook(payload)
		}
		if hook != "" && ch != nil {
			select {
			case ch <- webhookJob{url: hook, payload: payload}:
			default:
				log.Printf("[%s] antrean webhook penuh, pesan %s dijatuhkan", s.id, payload.ID)
			}
		}
	}
}

func resolvePN(ctx context.Context, cli *whatsmeow.Client, jid, alt types.JID) types.JID {
	if jid.Server != types.HiddenUserServer {
		return jid
	}
	if !alt.IsEmpty() && alt.Server == types.DefaultUserServer {
		return alt
	}
	if cli != nil && cli.Store != nil && cli.Store.LIDs != nil {
		if pn, err := cli.Store.LIDs.GetPNForLID(ctx, jid); err == nil && !pn.IsEmpty() {
			return pn
		}
	}
	return jid
}

func extractText(msg *waE2E.Message) string {
	if msg == nil {
		return ""
	}
	if msg.Conversation != nil && *msg.Conversation != "" {
		return *msg.Conversation
	}
	if msg.ExtendedTextMessage != nil && msg.ExtendedTextMessage.Text != nil {
		return *msg.ExtendedTextMessage.Text
	}
	return ""
}

func (s *AccountSession) setStatus(st string) {
	s.mu.Lock()
	s.status = st
	s.mu.Unlock()
}

func (s *AccountSession) setError(msg string) {
	s.mu.Lock()
	s.lastError = msg
	s.mu.Unlock()
}

func parseTargetJID(to string) (types.JID, error) {
	to = strings.TrimSpace(to)
	if to == "" {
		return types.EmptyJID, fmt.Errorf("tujuan tidak boleh kosong")
	}
	if strings.Contains(to, "@") {
		return types.ParseJID(to)
	}
	digits := normalizePhone(to)
	if len(digits) < 8 {
		return types.EmptyJID, fmt.Errorf("nomor tujuan tidak valid")
	}
	return types.NewJID(digits, types.DefaultUserServer), nil
}

func writeJSON(w http.ResponseWriter, code int, v interface{}) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

// ---------- Account Management Handlers (Master Only) ----------

func (m *Manager) handleAccounts(w http.ResponseWriter, r *http.Request) {
	info := getAuth(r)
	switch r.Method {
	case http.MethodGet:
		m.mu.RLock()
		ids := make([]string, 0, len(m.sessions))
		for id := range m.sessions {
			if info.IsMaster || id == info.AccountID {
				ids = append(ids, id)
			}
		}
		m.mu.RUnlock()
		sort.Strings(ids)
		items := make([]map[string]interface{}, 0, len(ids))
		for _, id := range ids {
			s := m.getSession(id)
			if s == nil {
				continue
			}
			s.mu.RLock()
			cli := s.client
			st := s.status
			perm := s.permanentDisconnect
			label := s.label
			devName := s.deviceName
			devPlat := s.devicePlatform
			hook := s.webhookURL
			grpMode := s.groupListenMode
			hasToken := s.tokenHash != ""
			s.mu.RUnlock()
			loggedIn := cli != nil && cli.IsLoggedIn()
			if perm {
				st = "disconnected"
			} else if loggedIn {
				st = "connected"
			}
			items = append(items, map[string]interface{}{
				"account_id":        id,
				"label":             label,
				"account_jid":       s.currentJID(),
				"status":            st,
				"connected":         loggedIn,
				"device_name":       devName,
				"device_platform":   devPlat,
				"webhook_active":    hook != "",
				"group_listen_mode": grpMode,
				"has_token":         hasToken,
			})
		}
		writeJSON(w, http.StatusOK, map[string]interface{}{
			"is_master":    info.IsMaster,
			"max_accounts": m.maxAccounts,
			"count":        len(items),
			"accounts":     items,
		})

	case http.MethodPost:
		if !info.IsMaster {
			writeJSON(w, http.StatusForbidden, map[string]string{"error": "hanya MASTER_API_KEY / API_KEY utama yang dapat menambah akun"})
			return
		}
		r.Body = http.MaxBytesReader(w, r.Body, maxBodyBytes)
		var req struct {
			ID             string `json:"id"`
			Label          string `json:"label"`
			DeviceName     string `json:"device_name"`
			DevicePlatform string `json:"device_platform"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "JSON tidak valid"})
			return
		}
		id := strings.TrimSpace(req.ID)
		if !validAcctIDRe.MatchString(id) {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "id akun hanya boleh huruf, angka, _ atau - (2-32 karakter)"})
			return
		}
		m.mu.RLock()
		count := len(m.sessions)
		_, exists := m.sessions[id]
		m.mu.RUnlock()
		if exists {
			writeJSON(w, http.StatusConflict, map[string]string{"error": "id akun sudah ada"})
			return
		}
		if count >= m.maxAccounts {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": fmt.Sprintf("batas MAX_ACCOUNTS (%d) tercapai", m.maxAccounts)})
			return
		}
		devName := envOrStr(req.DeviceName, m.defaultDevName)
		_, pairCli, platName := resolveDevicePlatform(envOrStr(req.DevicePlatform, m.defaultDevPlat))
		token := generateToken("wa_acc_", 16)
		tokHash := hashToken(token)
		label := strings.TrimSpace(req.Label)
		if label == "" {
			label = id
		}
		rec := AccountRecord{
			ID:             id,
			Label:          label,
			TokenHash:      tokHash,
			DeviceName:     devName,
			DevicePlatform: platName,
			GroupMode:      "all",
			AllowedGroups:  []string{},
			CreatedAt:      time.Now().Unix(),
		}
		if err := m.upsertAccount(rec); err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
			return
		}
		sess := &AccountSession{
			mgr:             m,
			id:              id,
			label:           label,
			tokenHash:       tokHash,
			deviceName:      devName,
			devicePlatform:  platName,
			pairClient:      pairCli,
			status:          "initializing",
			groupListenMode: "all",
			allowedGroups:   make(map[string]struct{}),
			stopCh:          make(chan struct{}),
		}
		m.mu.Lock()
		m.sessions[id] = sess
		m.tokenToAccount[tokHash] = id
		m.mu.Unlock()

		if err := sess.initClient(m.appCtx); err != nil {
			log.Printf("[%s] gagal init client baru: %v", id, err)
		}
		go sess.watchdogLoop(m.appCtx)

		writeJSON(w, http.StatusCreated, map[string]interface{}{
			"ok":            true,
			"account_id":    id,
			"label":         label,
			"account_token": token,
			"note":          "Simpan account_token ini sekarang; hanya ditampilkan sekali.",
		})

	case http.MethodDelete:
		if !info.IsMaster {
			writeJSON(w, http.StatusForbidden, map[string]string{"error": "hanya master key yang dapat menghapus akun"})
			return
		}
		id := strings.TrimSpace(r.URL.Query().Get("account_id"))
		if id == "" || id == "default" {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "sertakan ?account_id=... (akun 'default' tidak dapat dihapus, gunakan Logout)"})
			return
		}
		sess := m.getSession(id)
		if sess == nil {
			writeJSON(w, http.StatusNotFound, map[string]string{"error": "akun tidak ditemukan"})
			return
		}
		sess.stopOnce.Do(func() { close(sess.stopCh) })
		sess.mu.RLock()
		cli := sess.client
		tokHash := sess.tokenHash
		sess.mu.RUnlock()
		if cli != nil {
			cli.RemoveEventHandlers()
			if cli.IsLoggedIn() {
				_ = cli.Logout(r.Context())
			}
			cli.Disconnect()
			if cli.Store != nil && cli.Store.ID != nil {
				_ = cli.Store.Delete(r.Context())
			}
		}
		m.mu.Lock()
		delete(m.sessions, id)
		if tokHash != "" {
			delete(m.tokenToAccount, tokHash)
		}
		m.mu.Unlock()
		_, _ = m.metaDB.Exec(`DELETE FROM accounts WHERE id = ?`, id)
		if m.msgDB != nil {
			_, _ = m.msgDB.Exec(`DELETE FROM messages WHERE account_id = ?`, id)
		}
		writeJSON(w, http.StatusOK, map[string]interface{}{"ok": true, "deleted_account_id": id})

	default:
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "gunakan GET, POST, atau DELETE"})
	}
}

func envOrStr(val, fallback string) string {
	if s := strings.TrimSpace(val); s != "" {
		return s
	}
	return fallback
}

func (m *Manager) handleAccountTokenRotate(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "gunakan POST"})
		return
	}
	info := getAuth(r)
	if !info.IsMaster {
		writeJSON(w, http.StatusForbidden, map[string]string{"error": "hanya master key yang dapat membuat/merotasi account_token"})
		return
	}
	r.Body = http.MaxBytesReader(w, r.Body, maxBodyBytes)
	var req struct {
		AccountID string `json:"account_id"`
	}
	_ = json.NewDecoder(r.Body).Decode(&req)
	id := strings.TrimSpace(req.AccountID)
	if id == "" {
		id = info.AccountID
	}
	if id == "" {
		id = "default"
	}
	sess := m.getSession(id)
	if sess == nil {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "akun tidak ditemukan"})
		return
	}
	newToken := generateToken("wa_acc_", 16)
	newHash := hashToken(newToken)
	sess.mu.Lock()
	oldHash := sess.tokenHash
	sess.tokenHash = newHash
	sess.mu.Unlock()
	m.mu.Lock()
	if oldHash != "" {
		delete(m.tokenToAccount, oldHash)
	}
	m.tokenToAccount[newHash] = id
	m.mu.Unlock()
	sess.persist()
	writeJSON(w, http.StatusOK, map[string]interface{}{
		"ok":            true,
		"account_id":    id,
		"account_token": newToken,
		"note":          "Simpan account_token ini sekarang; hanya ditampilkan sekali.",
	})
}

// ---------- Per-Account API Handlers ----------

func (m *Manager) handleStatus(w http.ResponseWriter, r *http.Request) {
	s, err := m.resolveSession(r)
	if err != nil {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": err.Error()})
		return
	}
	s.mu.RLock()
	cli := s.client
	st := s.status
	qr := s.qrBase64
	pair := s.pairCode
	lastErr := s.lastError
	hook := s.webhookURL
	internalOn := s.internalWebhookEnabled
	internalCount := len(s.internalWebhookBuf)
	perm := s.permanentDisconnect
	grpMode := s.groupListenMode
	grpCount := len(s.allowedGroups)
	s.mu.RUnlock()

	jid := s.currentJID()
	loggedIn := cli != nil && cli.IsLoggedIn()
	if perm {
		st = "disconnected"
	} else if loggedIn {
		st = "connected"
	} else if st == "connected" {
		st = "reconnecting"
	}

	writeJSON(w, http.StatusOK, map[string]interface{}{
		"account_id":               s.id,
		"account_jid":              jid,
		"status":                   st,
		"connected":                loggedIn,
		"jid":                      jid,
		"qr_base64":                qr,
		"pair_code":                pair,
		"last_error":               lastErr,
		"webhook_url":              hook,
		"webhook_active":           hook != "",
		"webhook_internal_enabled": internalOn,
		"webhook_internal_count":   internalCount,
		"webhook_internal_limit":   internalWebhookCap,
		"history_enabled":          m.msgDB != nil,
		"history_ttl_hours":        int(m.historyTTL / time.Hour),
		"group_listen_mode":        grpMode,
		"allowed_groups_count":     grpCount,
	})
}

func (m *Manager) handlePair(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "gunakan POST"})
		return
	}
	s, err := m.resolveSession(r)
	if err != nil {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": err.Error()})
		return
	}
	r.Body = http.MaxBytesReader(w, r.Body, maxBodyBytes)
	var req struct {
		Phone string `json:"phone"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "JSON tidak valid"})
		return
	}
	digits := normalizePhone(req.Phone)
	if len(digits) < 8 {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "masukkan nomor HP yang valid"})
		return
	}
	s.mu.RLock()
	cli := s.client
	devName := s.deviceName
	pairCli := s.pairClient
	s.mu.RUnlock()
	if cli == nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "client belum siap"})
		return
	}
	if cli.Store.ID != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "sudah login; logout dulu jika ingin ganti akun"})
		return
	}
	if !cli.IsConnected() {
		if err := cli.Connect(); err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "gagal terhubung ke server WA: " + err.Error()})
			return
		}
	}
	code, err := cli.PairPhone(r.Context(), digits, true, pairCli, devName)
	if err != nil {
		s.setError(err.Error())
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	s.mu.Lock()
	s.pairCode = code
	s.lastError = ""
	s.mu.Unlock()
	writeJSON(w, http.StatusOK, map[string]interface{}{
		"account_id": s.id,
		"pair_code":  code,
	})
}

func (m *Manager) handleWebhook(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "gunakan POST"})
		return
	}
	s, err := m.resolveSession(r)
	if err != nil {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": err.Error()})
		return
	}
	r.Body = http.MaxBytesReader(w, r.Body, maxBodyBytes)
	var req struct {
		URL string `json:"url"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "JSON tidak valid"})
		return
	}
	url := strings.TrimSpace(req.URL)
	if url != "" {
		m.ensureWebhookWorkers()
	}
	s.mu.Lock()
	s.webhookURL = url
	s.mu.Unlock()
	s.persist()
	writeJSON(w, http.StatusOK, map[string]interface{}{
		"account_id":     s.id,
		"account_jid":    s.currentJID(),
		"webhook_url":    url,
		"webhook_active": url != "",
	})
}

func (m *Manager) handleInternalWebhook(w http.ResponseWriter, r *http.Request) {
	s, err := m.resolveSession(r)
	if err != nil {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": err.Error()})
		return
	}
	switch r.Method {
	case http.MethodGet:
		s.mu.RLock()
		enabled := s.internalWebhookEnabled
		n := len(s.internalWebhookBuf)
		items := make([]WebhookPayload, n)
		for i := 0; i < n; i++ {
			items[i] = s.internalWebhookBuf[n-1-i]
		}
		s.mu.RUnlock()
		writeJSON(w, http.StatusOK, map[string]interface{}{
			"account_id":  s.id,
			"account_jid": s.currentJID(),
			"enabled":     enabled,
			"count":       n,
			"limit":       internalWebhookCap,
			"items":       items,
		})
	case http.MethodDelete:
		s.mu.Lock()
		s.internalWebhookBuf = nil
		enabled := s.internalWebhookEnabled
		s.mu.Unlock()
		writeJSON(w, http.StatusOK, map[string]interface{}{
			"account_id":  s.id,
			"account_jid": s.currentJID(),
			"enabled":     enabled,
			"count":       0,
			"limit":       internalWebhookCap,
		})
	default:
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "gunakan GET atau DELETE"})
	}
}

func (m *Manager) handleInternalWebhookToggle(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "gunakan POST"})
		return
	}
	s, err := m.resolveSession(r)
	if err != nil {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": err.Error()})
		return
	}
	r.Body = http.MaxBytesReader(w, r.Body, maxBodyBytes)
	var req struct {
		Enabled bool `json:"enabled"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "JSON tidak valid"})
		return
	}
	s.mu.Lock()
	s.internalWebhookEnabled = req.Enabled
	if !req.Enabled {
		s.internalWebhookBuf = nil
	}
	count := len(s.internalWebhookBuf)
	s.mu.Unlock()
	s.persist()
	writeJSON(w, http.StatusOK, map[string]interface{}{
		"account_id":  s.id,
		"account_jid": s.currentJID(),
		"enabled":     req.Enabled,
		"count":       count,
		"limit":       internalWebhookCap,
	})
}

func (m *Manager) handleGroupSettings(w http.ResponseWriter, r *http.Request) {
	s, err := m.resolveSession(r)
	if err != nil {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": err.Error()})
		return
	}
	switch r.Method {
	case http.MethodGet:
		s.mu.RLock()
		mode := s.groupListenMode
		groups := make([]string, 0, len(s.allowedGroups))
		for g := range s.allowedGroups {
			groups = append(groups, g)
		}
		s.mu.RUnlock()
		sort.Strings(groups)
		writeJSON(w, http.StatusOK, map[string]interface{}{
			"account_id":  s.id,
			"account_jid": s.currentJID(),
			"mode":        mode,
			"groups":      groups,
		})
	case http.MethodPost:
		r.Body = http.MaxBytesReader(w, r.Body, maxBodyBytes)
		var cfg GroupFilterConfig
		if err := json.NewDecoder(r.Body).Decode(&cfg); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "JSON tidak valid"})
			return
		}
		mode := strings.ToLower(strings.TrimSpace(cfg.Mode))
		if mode != "all" && mode != "allowlist" && mode != "none" {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "mode harus all, allowlist, atau none"})
			return
		}
		groups := normalizeGroupList(cfg.Groups)
		s.mu.Lock()
		s.groupListenMode = mode
		s.allowedGroups = makeGroupSet(groups)
		s.mu.Unlock()
		s.persist()
		writeJSON(w, http.StatusOK, map[string]interface{}{
			"account_id":  s.id,
			"account_jid": s.currentJID(),
			"mode":        mode,
			"groups":      groups,
		})
	default:
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "gunakan GET atau POST"})
	}
}

func (m *Manager) handleGroups(w http.ResponseWriter, r *http.Request) {
	s, err := m.resolveSession(r)
	if err != nil {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": err.Error()})
		return
	}
	s.mu.RLock()
	cli := s.client
	s.mu.RUnlock()
	if cli == nil || !cli.IsLoggedIn() {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "WA belum terhubung"})
		return
	}
	groups, err := cli.GetJoinedGroups(r.Context())
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	items := make([]map[string]string, 0, len(groups))
	for _, g := range groups {
		items = append(items, map[string]string{
			"name": g.Name,
			"jid":  g.JID.String(),
		})
	}
	writeJSON(w, http.StatusOK, map[string]interface{}{
		"account_id":  s.id,
		"account_jid": s.currentJID(),
		"groups":      items,
	})
}

func (m *Manager) handleMessages(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "gunakan GET"})
		return
	}
	s, err := m.resolveSession(r)
	if err != nil {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": err.Error()})
		return
	}
	if m.msgDB == nil {
		writeJSON(w, http.StatusOK, map[string]interface{}{
			"account_id":  s.id,
			"account_jid": s.currentJID(),
			"enabled":     false,
			"ttl_hours":   0,
			"count":       0,
			"items":       []StoredMessage{},
		})
		return
	}
	limit := 50
	if rawLimit := strings.TrimSpace(r.URL.Query().Get("limit")); rawLimit != "" {
		if n, err := strconv.Atoi(rawLimit); err == nil && n > 0 {
			if n > 200 {
				n = 200
			}
			limit = n
		}
	}
	chatFilter := strings.TrimSpace(r.URL.Query().Get("chat"))
	var rows *sql.Rows
	if chatFilter != "" {
		if jid, jerr := parseTargetJID(chatFilter); jerr == nil {
			chatFilter = jid.ToNonAD().String()
		}
		rows, err = m.msgDB.Query(
			`SELECT account_id, id, chat, sender, sender_name, from_me, is_group, text, ts FROM messages WHERE account_id = ? AND chat = ? ORDER BY ts DESC LIMIT ?`,
			s.id, chatFilter, limit,
		)
	} else {
		rows, err = m.msgDB.Query(
			`SELECT account_id, id, chat, sender, sender_name, from_me, is_group, text, ts FROM messages WHERE account_id = ? ORDER BY ts DESC LIMIT ?`,
			s.id, limit,
		)
	}
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	defer rows.Close()
	items := make([]StoredMessage, 0, limit)
	for rows.Next() {
		var msg StoredMessage
		var fromMeInt, isGroupInt int
		if rows.Scan(&msg.AccountID, &msg.ID, &msg.Chat, &msg.Sender, &msg.SenderName, &fromMeInt, &isGroupInt, &msg.Text, &msg.Timestamp) != nil {
			continue
		}
		msg.FromMe = fromMeInt != 0
		msg.IsGroup = isGroupInt != 0
		items = append(items, msg)
	}
	writeJSON(w, http.StatusOK, map[string]interface{}{
		"account_id":  s.id,
		"account_jid": s.currentJID(),
		"enabled":     true,
		"ttl_hours":   int(m.historyTTL / time.Hour),
		"count":       len(items),
		"items":       items,
	})
}

func (m *Manager) handleSend(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "gunakan POST"})
		return
	}
	s, err := m.resolveSession(r)
	if err != nil {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": err.Error()})
		return
	}
	r.Body = http.MaxBytesReader(w, r.Body, maxBodyBytes)
	var req struct {
		To      string `json:"to"`
		Text    string `json:"text"`
		ReplyTo string `json:"reply_to"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "JSON tidak valid"})
		return
	}
	if strings.TrimSpace(req.Text) == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "pesan teks tidak boleh kosong"})
		return
	}
	replyID := strings.TrimSpace(req.ReplyTo)
	toRaw := strings.TrimSpace(req.To)
	var (
		savedReply StoredMessage
		replied    bool
	)
	if replyID != "" {
		if saved, ok := m.getMessage(s.id, replyID); ok {
			savedReply = saved
			replied = true
			if toRaw == "" {
				toRaw = saved.Chat
			}
		} else if toRaw == "" {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "tujuan kosong dan reply_to tidak ditemukan di riwayat 7x24 jam"})
			return
		}
	}
	jid, err := parseTargetJID(toRaw)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	s.mu.RLock()
	cli := s.client
	s.mu.RUnlock()
	if cli == nil || !cli.IsLoggedIn() || cli.Store.ID == nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "WA belum terhubung"})
		return
	}
	var msg *waE2E.Message
	if replied {
		ctxInfo := &waE2E.ContextInfo{
			StanzaID:      proto.String(savedReply.ID),
			QuotedMessage: &waE2E.Message{Conversation: proto.String(savedReply.Text)},
		}
		if savedReply.Sender != "" {
			ctxInfo.Participant = proto.String(savedReply.Sender)
		} else if jid.Server == types.DefaultUserServer || jid.Server == types.HiddenUserServer {
			ctxInfo.Participant = proto.String(jid.ToNonAD().String())
		}
		msg = &waE2E.Message{
			ExtendedTextMessage: &waE2E.ExtendedTextMessage{
				Text:        proto.String(req.Text),
				ContextInfo: ctxInfo,
			},
		}
	} else {
		// Tanpa reply_to atau tidak ditemukan di riwayat: kirim sebagai pesan teks biasa
		msg = &waE2E.Message{Conversation: proto.String(req.Text)}
	}
	resp, err := cli.SendMessage(r.Context(), jid, msg)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	selfJID := cli.Store.ID.ToNonAD().String()
	m.saveMessage(StoredMessage{
		AccountID: s.id,
		ID:        resp.ID,
		Chat:      jid.ToNonAD().String(),
		Sender:    selfJID,
		FromMe:    true,
		IsGroup:   jid.Server == types.GroupServer,
		Text:      req.Text,
		Timestamp: resp.Timestamp.Unix(),
	})
	writeJSON(w, http.StatusOK, map[string]interface{}{
		"ok":          true,
		"account_id":  s.id,
		"account_jid": selfJID,
		"id":          resp.ID,
		"to":          jid.String(),
		"replied":     replied,
		"timestamp":   resp.Timestamp.UTC().Format(time.RFC3339),
	})
}

func (m *Manager) handleDeleteEveryone(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "gunakan POST"})
		return
	}
	s, err := m.resolveSession(r)
	if err != nil {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": err.Error()})
		return
	}
	r.Body = http.MaxBytesReader(w, r.Body, maxBodyBytes)
	var req struct {
		To        string `json:"to"`
		MessageID string `json:"message_id"`
		Sender    string `json:"sender"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "JSON tidak valid"})
		return
	}
	msgID := strings.TrimSpace(req.MessageID)
	if msgID == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "message_id tidak boleh kosong"})
		return
	}
	toRaw := strings.TrimSpace(req.To)
	rawSender := strings.TrimSpace(req.Sender)
	if saved, ok := m.getMessage(s.id, msgID); ok {
		if toRaw == "" {
			toRaw = saved.Chat
		}
		if rawSender == "" && !saved.FromMe && saved.IsGroup {
			rawSender = saved.Sender
		}
	}
	chatJID, err := parseTargetJID(toRaw)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	senderJID := types.EmptyJID
	if rawSender != "" {
		senderJID, err = parseTargetJID(rawSender)
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "sender tidak valid: " + err.Error()})
			return
		}
	}
	s.mu.RLock()
	cli := s.client
	s.mu.RUnlock()
	if cli == nil || !cli.IsLoggedIn() || cli.Store.ID == nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "WA belum terhubung"})
		return
	}
	resp, err := cli.SendMessage(r.Context(), chatJID, cli.BuildRevoke(chatJID, senderJID, msgID))
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]interface{}{
		"ok":                true,
		"account_id":        s.id,
		"account_jid":       s.currentJID(),
		"mode":              "everyone",
		"id":                resp.ID,
		"target_message_id": msgID,
		"to":                chatJID.String(),
		"timestamp":         resp.Timestamp.UTC().Format(time.RFC3339),
	})
}

func (m *Manager) handleDeleteMe(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "gunakan POST"})
		return
	}
	s, err := m.resolveSession(r)
	if err != nil {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": err.Error()})
		return
	}
	r.Body = http.MaxBytesReader(w, r.Body, maxBodyBytes)
	var req struct {
		To        string `json:"to"`
		MessageID string `json:"message_id"`
		FromMe    *bool  `json:"from_me"`
		Sender    string `json:"sender"`
		Timestamp int64  `json:"timestamp"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "JSON tidak valid"})
		return
	}
	msgID := strings.TrimSpace(req.MessageID)
	if msgID == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "message_id tidak boleh kosong"})
		return
	}
	toRaw := strings.TrimSpace(req.To)
	rawSender := strings.TrimSpace(req.Sender)
	ts := req.Timestamp
	fromMe := false
	if req.FromMe != nil {
		fromMe = *req.FromMe
	}
	if saved, ok := m.getMessage(s.id, msgID); ok {
		if toRaw == "" {
			toRaw = saved.Chat
		}
		if req.FromMe == nil {
			fromMe = saved.FromMe
		}
		if rawSender == "" && !fromMe && saved.IsGroup {
			rawSender = saved.Sender
		}
		if ts <= 0 {
			ts = saved.Timestamp
		}
	}
	chatJID, err := parseTargetJID(toRaw)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	fromMeStr := "0"
	participant := "0"
	if fromMe {
		fromMeStr = "1"
	} else if chatJID.Server == types.GroupServer && rawSender != "" {
		senderJID, err := parseTargetJID(rawSender)
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "sender tidak valid: " + err.Error()})
			return
		}
		participant = senderJID.ToNonAD().String()
	}
	if ts <= 0 {
		ts = time.Now().Unix()
	}
	s.mu.RLock()
	cli := s.client
	s.mu.RUnlock()
	if cli == nil || !cli.IsLoggedIn() || cli.Store.ID == nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "WA belum terhubung"})
		return
	}
	patch := appstate.PatchInfo{
		Timestamp: time.Now(),
		Type:      appstate.WAPatchRegularHigh,
		Mutations: []appstate.MutationInfo{{
			Index:   []string{appstate.IndexDeleteMessageForMe, chatJID.ToNonAD().String(), msgID, fromMeStr, participant},
			Version: 3,
			Value: &waSyncAction.SyncActionValue{
				DeleteMessageForMeAction: &waSyncAction.DeleteMessageForMeAction{
					DeleteMedia:      proto.Bool(false),
					MessageTimestamp: proto.Int64(ts),
				},
			},
		}},
	}
	if err := cli.SendAppState(r.Context(), patch); err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]interface{}{
		"ok":                true,
		"account_id":        s.id,
		"account_jid":       s.currentJID(),
		"mode":              "me",
		"target_message_id": msgID,
		"to":                chatJID.String(),
		"from_me":           fromMe,
	})
}

func (m *Manager) handleLogout(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "gunakan POST"})
		return
	}
	var req struct {
		AccountID string `json:"account_id"`
	}
	if r.Body != nil {
		r.Body = http.MaxBytesReader(w, r.Body, maxBodyBytes)
		_ = json.NewDecoder(r.Body).Decode(&req)
	}
	info := getAuth(r)
	var s *AccountSession
	if !info.IsMaster {
		s = m.getSession(info.AccountID)
	} else {
		targetID := strings.TrimSpace(req.AccountID)
		if targetID == "" {
			targetID = strings.TrimSpace(info.AccountID)
		}
		if targetID == "" {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "wajib sertakan account_id (header X-Account-ID atau body {\"account_id\":\"...\"}) agar tidak salah logout akun lain"})
			return
		}
		if req.AccountID != "" && info.AccountID != "" && strings.TrimSpace(req.AccountID) != info.AccountID {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "account_id di body tidak cocok dengan header X-Account-ID"})
			return
		}
		s = m.getSession(targetID)
	}
	if s == nil {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "akun tidak ditemukan"})
		return
	}

	s.mu.Lock()
	oldCli := s.client
	s.client = nil
	s.jidStr = ""
	s.qrBase64 = ""
	s.pairCode = ""
	s.lastError = ""
	s.permanentDisconnect = false
	s.downSince = time.Time{}
	s.status = "awaiting_pair"
	s.mu.Unlock()

	if oldCli != nil {
		oldCli.RemoveEventHandlers()
		if oldCli.IsLoggedIn() {
			if err := oldCli.Logout(r.Context()); err != nil {
				log.Printf("[%s] logout remote gagal: %v", s.id, err)
			}
		}
		oldCli.Disconnect()
		if oldCli.Store != nil && oldCli.Store.ID != nil {
			if err := oldCli.Store.Delete(r.Context()); err != nil {
				log.Printf("[%s] gagal hapus store sesi lama: %v", s.id, err)
			}
		}
	}
	s.persist()

	// Always spin up a brand-new device for this account so QR appears immediately
	if err := s.initClientMode(m.appCtx, true); err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	// Wait briefly (up to 3s) for first QR frame so response/UI shows QR immediately
	for i := 0; i < 15; i++ {
		s.mu.RLock()
		hasQR := s.qrBase64 != ""
		s.mu.RUnlock()
		if hasQR {
			break
		}
		time.Sleep(200 * time.Millisecond)
	}
	s.mu.RLock()
	qr := s.qrBase64
	s.mu.RUnlock()
	writeJSON(w, http.StatusOK, map[string]interface{}{
		"ok":         true,
		"account_id": s.id,
		"status":     "awaiting_pair",
		"qr_ready":   qr != "",
	})
}

// ---------- HTML Views (In-Page Password-Only Login, No Popup!) ----------

func (m *Manager) handleUI(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path != "/" {
		http.NotFound(w, r)
		return
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	_, _ = w.Write([]byte(indexHTML))
}

func (m *Manager) handleDoc(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	_, _ = w.Write([]byte(docHTML))
}

const indexHTML = `<!doctype html>
<html lang="id">
<head>
  <meta charset="utf-8" />
  <meta name="viewport" content="width=device-width,initial-scale=1" />
  <title>WA Gateway Slim</title>
  <style>
    :root { color-scheme: light dark; --bg:#f4f6f5; --card:#fff; --text:#17201c; --muted:#55635d; --line:#d9e0dc; --soft:#e9eeeb; --accent:#0f7a43; --danger:#b42318; }
    @media (prefers-color-scheme: dark) { :root { --bg:#101613; --card:#18201c; --text:#e6ece9; --muted:#a3b1ab; --line:#2e3a34; --soft:#25302a; } }
    * { box-sizing: border-box; }
    body { font-family: system-ui, -apple-system, sans-serif; max-width: 580px; margin: 28px auto; padding: 0 16px; background: #f6f7f9; color: #181a1f; }
    .card { background: #fff; border: 1px solid #e3e6eb; border-radius: 12px; padding: 18px; margin-bottom: 14px; }
    h1 { font-size: 20px; margin: 0 0 6px; }
    h2 { font-size: 15px; margin: 0 0 10px; }
    a { color: #2563eb; text-decoration: none; }
    a:hover { text-decoration: underline; }
    .row { display: flex; align-items: center; justify-content: space-between; gap: 8px; flex-wrap: wrap; }
    .btn-row { display: flex; gap: 8px; margin-top: 10px; }
    .btn-row button { margin-top: 0; }
    .badge { display: inline-block; padding: 4px 10px; border-radius: 999px; font-size: 12px; font-weight: 600; background: #e8ecf2; }
    .badge.ok { background: #d9f7e5; color: #0f6b36; }
    .badge.warn { background: #fff2cc; color: #7a5200; }
    .badge.err { background: #fee2e2; color: #b91c1c; }
    input, textarea, select, button { width: 100%; font: inherit; font-size: 14px; padding: 9px 11px; border-radius: 8px; border: 1px solid #cfd5de; margin-top: 6px; }
    textarea { min-height: 76px; resize: vertical; }
    button { background: #16a34a; color: #fff; border: none; font-weight: 600; cursor: pointer; margin-top: 10px; }
    button.sec { background: #e9edf3; color: #1f2430; }
    button.danger { background: #dc2626; }
    button.small { width: auto; padding: 6px 12px; margin-top: 0; font-size: 13px; }
    #qrBox { text-align: center; margin-top: 12px; }
    #qrBox img { border: 1px solid #e3e6eb; border-radius: 8px; max-width: 260px; width: 100%; }
    .code { font-size: 24px; font-weight: 700; letter-spacing: 3px; text-align: center; padding: 12px; background: #f0f4ff; border-radius: 8px; margin-top: 10px; }
    .muted { font-size: 12px; color: #5b6472; margin-top: 6px; }
    .msg { font-size: 13px; margin-top: 8px; min-height: 18px; }
    .err { color: #b91c1c; }
    .oktxt { color: #15803d; }
    .group-item { font-size: 13px; padding: 6px 8px; border: 1px solid #e6e9ef; border-radius: 6px; margin-top: 6px; cursor: pointer; background: #fafbfc; }
    .group-item:hover { background: #eef6ff; }
    .switch { position: relative; display: inline-block; width: 42px; height: 24px; flex-shrink: 0; }
    .switch input { opacity: 0; width: 0; height: 0; margin: 0; }
    .slider { position: absolute; cursor: pointer; inset: 0; background: #cbd5e1; border-radius: 999px; transition: .2s; }
    .slider:before { position: absolute; content: ""; height: 18px; width: 18px; left: 3px; bottom: 3px; background: #fff; border-radius: 50%; transition: .2s; }
    .switch input:checked + .slider { background: #16a34a; }
    .switch input:checked + .slider:before { transform: translateX(18px); }
    .hook-item { font-size: 12px; padding: 7px 9px; border: 1px solid #e6e9ef; border-radius: 6px; margin-top: 6px; background: #fafbfc; word-break: break-word; }
    .hidden { display: none; }
    body { background:var(--bg); color:var(--text); max-width:1040px; line-height:1.45; }
    #loginView { max-width:420px; margin:10vh auto; }
    .card { background:var(--card); border-color:var(--line); min-width:0; }
    .muted { color:var(--muted); } a { color:inherit; text-decoration:underline; }
    input,textarea,select { background:var(--card); color:var(--text); border-color:var(--line); }
    button { background:var(--accent); min-height:40px; } button.sec,.badge { background:var(--soft); color:var(--text); }
    button.danger { background:var(--danger); } button.small { min-height:34px; }
    button:disabled { opacity:.55; cursor:wait; }
    :focus-visible, .switch input:focus-visible + .slider { outline:2px solid var(--accent); outline-offset:2px; }
    .group-item,.hook-item,.code,#addAcctBox { background:var(--soft)!important; border-color:var(--line)!important; }
    .group-item:hover { filter:brightness(.96); }
    label.field { display:block; font-size:13px; font-weight:600; margin-top:10px; }
    .btn-row { flex-wrap:wrap; } .btn-row button:not(.small) { flex:1 1 160px; width:auto; }
    #groupsList,#grpPicker,#internalList { max-height:260px; overflow:auto; overflow-wrap:anywhere; }
    .hidden { display:none!important; }
    @media (min-width:860px) { #appView { display:grid; grid-template-columns:1fr 1fr; gap:14px; align-items:start; } #appView>.card { margin:0; } #appView>.card:first-child { grid-column:1/-1; } }
    @media (prefers-reduced-motion:reduce) { * { transition:none!important; } }
  </style>
</head>
<body>
  <!-- In-page login (password/API_KEY only, NO username, NO browser popup) -->
  <div id="loginView" class="card">
    <h1>WA Gateway Slim</h1>
    <p class="muted" style="margin-top:2px;">Masukkan <strong>API_KEY</strong> (atau <code>account_token</code>) untuk membuka dashboard. Tidak perlu username.</p>
    <form onsubmit="doLogin(event)">
      <label class="field" for="loginKey">API key atau token akun</label>
      <input id="loginKey" type="password" placeholder="API_KEY / MASTER_API_KEY / account_token" autocomplete="current-password" required />
      <button type="submit">Masuk</button>
    </form>
    <div id="loginMsg" role="status" class="msg err"></div>
    <div style="margin-top:10px;"><a href="/doc" class="muted">Dokumentasi (/doc)</a></div>
  </div>

  <!-- Dashboard View -->
  <div id="appView" class="hidden">
    <div class="card">
      <div class="row">
        <div>
          <h1>WA Gateway Slim</h1>
          <div id="jid" class="muted">Memuat status...</div>
        </div>
        <div class="row">
          <span id="badge" class="badge">...</span>
          <button class="small sec" onclick="refresh()">Refresh</button>
          <button id="logoutBtn" class="small danger hidden" onclick="doLogout()">Putuskan WhatsApp</button>
          <button class="small sec" onclick="doUILogout()" title="Keluar dari dashboard">Keluar</button>
        </div>
      </div>

      <!-- Account Switcher -->
      <div id="acctBar" style="margin-top:12px;padding-top:10px;border-top:1px solid #eef0f4;">
        <div class="row">
          <label for="acctSelect" class="muted" style="margin:0;">Akun Aktif:</label>
          <select id="acctSelect" onchange="switchAccount(this.value)" style="width:auto;min-width:190px;margin:0;padding:5px 8px;font-size:13px;"></select>
          <button id="toggleAddAcctBtn" class="small sec hidden" onclick="toggleAddAccount()">+ Akun</button>
        </div>
        <div id="addAcctBox" class="hidden" style="margin-top:10px;padding:10px;background:#f8fafc;border:1px solid #e3e6eb;border-radius:8px;">
          <label class="field" for="newAcctId">ID akun</label>
          <input id="newAcctId" placeholder="ID akun (huruf/angka/_/-, mis. cs_toko)" />
          <label class="field" for="newAcctLabel">Nama akun</label>
          <input id="newAcctLabel" placeholder="Label (mis. CS Toko)" />
          <div class="btn-row">
            <button onclick="createAccount()">Buat Akun Baru</button>
            <button class="sec" onclick="rotateToken()">Buat/Reset Token Akun Aktif</button>
          </div>
          <div id="acctMsg" role="status" class="msg"></div>
        </div>
      </div>

      <div class="row" style="margin-top:8px;">
        <div id="pollInfo" class="muted"></div>
        <a href="/doc" class="muted">Dokumentasi (/doc)</a>
      </div>
      <div id="topErr" role="status" class="msg err"></div>
    </div>

    <div id="pairCard" class="card hidden">
      <h2>Tautkan Perangkat (QR atau Nomor HP)</h2>
      <div id="qrBox" class="muted">Menunggu QR code...</div>
      <hr style="border:none;border-top:1px solid #eef0f4;margin:16px 0;" />
      <label for="phone" class="muted">Atau login via nomor HP (contoh: 08123456789 atau 628123456789):</label>
      <input id="phone" placeholder="08123456789" />
      <button class="sec" onclick="requestPair()">Minta Kode Pairing</button>
      <div class="muted">Kode pairing mengikuti masa aktif sesi QR (sekitar 160 detik).</div>
      <div id="pairCode" class="code hidden"></div>
      <div id="pairMsg" role="status" class="msg"></div>
    </div>

    <div class="card">
      <div class="row">
        <h2 style="margin:0;">Webhook Pesan Masuk (Teks Saja)</h2>
        <span id="hookBadge" class="badge">Nonaktif</span>
      </div>
      <label class="field" for="webhook">URL webhook eksternal</label>
      <input id="webhook" placeholder="Kosongkan untuk menonaktifkan webhook eksternal" />
      <div class="btn-row">
        <button class="sec" onclick="saveWebhook(false)">Simpan &amp; Aktifkan</button>
        <button class="sec" onclick="saveWebhook(true)">Nonaktifkan</button>
      </div>
      <div id="hookMsg" role="status" class="msg"></div>
      <hr style="border:none;border-top:1px solid #eef0f4;margin:14px 0;" />
      <div class="row">
        <div>
          <strong style="font-size:14px;">Webhook Internal (Default)</strong>
          <div id="internalInfo" class="muted" style="margin-top:2px;">Buffer RAM maks 50 pesan (0/50)</div>
        </div>
        <div class="row" style="gap:8px;">
          <span id="internalBadge" class="badge">Nonaktif</span>
          <label class="switch" title="Aktifkan/nonaktifkan webhook internal">
            <input id="internalSwitch" type="checkbox" onchange="toggleInternalWebhook(this.checked)" />
            <span class="slider"></span>
          </label>
        </div>
      </div>
      <div class="btn-row">
        <button class="sec small" onclick="loadInternalWebhook()">Lihat Pesan</button>
        <button class="sec small" onclick="clearInternalWebhook()">Bersihkan</button>
      </div>
      <div id="internalMsg" role="status" class="msg"></div>
      <div id="internalList"></div>
    </div>

    <div class="card">
      <div class="row">
        <h2 style="margin:0;">Pengaturan Grup yang Didengar</h2>
        <span id="grpModeBadge" class="badge">all</span>
      </div>
      <p class="muted">Saring grup yang diproses agar grup trafik tinggi tidak membebani DB maupun webhook.</p>
      <label class="field" for="grpMode">Grup yang diproses</label>
      <select id="grpMode">
        <option value="all">Semua Grup (all)</option>
        <option value="allowlist">Hanya Grup Terpilih (allowlist)</option>
        <option value="none">Tidak Ada Grup / Personal Saja (none)</option>
      </select>
      <label class="field" for="grpAllowlist">Daftar JID grup</label>
      <textarea id="grpAllowlist" placeholder="Satu JID grup per baris, contoh: 1203630xxxxxxxxx@g.us"></textarea>
      <div class="btn-row">
        <button onclick="saveGroupFilter()">Simpan Filter Grup</button>
        <button class="sec" onclick="pickGroups()">Pilih dari Daftar Grup</button>
      </div>
      <div id="grpFilterMsg" role="status" class="msg"></div>
      <div id="grpPicker"></div>
    </div>

    <div class="card">
      <h2>Kirim Pesan Teks (Personal / Grup)</h2>
      <label class="field" for="to">Tujuan</label>
      <input id="to" placeholder="08123456789 atau 1203630xxxx@g.us (opsional jika reply_to diisi)" />
      <label class="field" for="text">Pesan</label>
      <textarea id="text" placeholder="Tulis pesan teks..."></textarea>
      <label class="field" for="replyTo">ID pesan yang dibalas (opsional)</label>
      <input id="replyTo" placeholder="ID pesan yang dibalas (reply_to, opsional — bila tidak ada di riwayat 7x24j dikirim sebagai pesan biasa)" />
      <button onclick="sendMsg()">Kirim Pesan</button>
      <button class="sec" onclick="loadGroups()">Muat Daftar Grup</button>
      <div id="sendMsgRes" role="status" class="msg"></div>
      <div id="groupsList"></div>
    </div>

    <div class="card">
      <h2>Hapus Pesan</h2>
      <label class="field" for="delMsgId">ID pesan</label>
      <input id="delMsgId" placeholder="ID pesan (message_id)" />
      <label class="field" for="delTo">Chat tujuan (opsional)</label>
      <input id="delTo" placeholder="Chat tujuan (otomatis jika ada di riwayat 7x24j)" />
      <label class="field" for="delSender">Pengirim asli (opsional)</label>
      <input id="delSender" placeholder="Pengirim asli (opsional, grup pesan orang lain)" />
      <label class="muted" style="display:flex;align-items:center;gap:6px;margin-top:8px;cursor:pointer;">
        <input id="delFromMe" type="checkbox" checked style="width:auto;margin:0;" />
        Pesan milik saya sendiri (khusus Hapus untuk Saya)
      </label>
      <div class="btn-row">
        <button class="sec" onclick="deleteMsg('me')">Hapus untuk Saya</button>
        <button class="danger" onclick="deleteMsg('everyone')">Hapus untuk Semua</button>
      </div>
      <div id="delMsgRes" role="status" class="msg"></div>
    </div>
  </div>

  <script>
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

    initAuth();
  </script>
</body>
</html>
`

const docHTML = `<!doctype html>
<html lang="id">
<head>
  <meta charset="utf-8" />
  <meta name="viewport" content="width=device-width,initial-scale=1" />
  <title>Dokumentasi — WA Gateway Slim</title>
  <style>
    :root { color-scheme: light; }
    * { box-sizing: border-box; }
    body { font-family: system-ui, -apple-system, sans-serif; max-width: 780px; margin: 28px auto; padding: 0 16px 40px; background: #f6f7f9; color: #181a1f; line-height: 1.55; }
    .card { background: #fff; border: 1px solid #e3e6eb; border-radius: 12px; padding: 20px; margin-bottom: 14px; }
    h1 { font-size: 22px; margin: 0 0 6px; }
    h2 { font-size: 16px; margin: 0 0 10px; }
    a { color: #2563eb; text-decoration: none; }
    a:hover { text-decoration: underline; }
    table { width: 100%; border-collapse: collapse; font-size: 13px; margin-top: 8px; }
    th, td { text-align: left; padding: 8px 10px; border-bottom: 1px solid #e8ecf2; vertical-align: top; }
    th { background: #f8fafc; font-weight: 600; }
    code { background: #f1f3f6; padding: 2px 5px; border-radius: 4px; font-size: 12.5px; }
    pre { background: #181a1f; color: #f3f4f6; padding: 12px 14px; border-radius: 8px; overflow-x: auto; font-size: 12.5px; line-height: 1.45; }
    pre code { background: none; color: inherit; padding: 0; border-radius: 0; font-size: inherit; }
    .muted { font-size: 12.5px; color: #5b6472; }
    .top { display: flex; justify-content: space-between; align-items: center; flex-wrap: wrap; gap: 8px; }
  </style>
</head>
<body>
  <div class="card">
    <div class="top">
      <div>
        <h1>Dokumentasi WA Gateway Slim</h1>
        <div class="muted">Multi-akun persisten, teks saja, hemat RAM &amp; SQLite terpisah — Host: <code id="host"></code></div>
      </div>
      <a href="/">&larr; Kembali ke Dashboard</a>
    </div>
  </div>

  <div class="card">
    <h2>1. Autentikasi (Tanpa Popup Username)</h2>
    <ul>
      <li><strong>Web UI (<code>/</code>):</strong> login langsung di dalam halaman cukup memakai <strong><code>API_KEY</code></strong> / <strong><code>MASTER_API_KEY</code></strong> atau <strong><code>account_token</code></strong> (tanpa username &amp; tanpa popup alert browser).</li>
      <li><strong>API (Header Bearer — disarankan):</strong> <code>Authorization: Bearer &lt;TOKEN&gt;</code>.</li>
      <li><strong>Master key + penanda akun:</strong> gunakan <code>MASTER_API_KEY</code> (fallback ke <code>API_KEY</code>) bersama header <code>X-Account-ID: &lt;id&gt;</code> atau query <code>?account_id=&lt;id&gt;</code>. Bila tidak diisi, otomatis ke akun <code>default</code>.</li>
      <li><strong>Token per akun:</strong> <code>account_token</code> (dari <code>POST /accounts</code> atau <code>POST /accounts/token</code>) otomatis terkunci ke akun tersebut.</li>
      <li>Semua <code>POST</code> wajib mengirim <code>Content-Type: application/json</code> (batas body 64 KB).</li>
    </ul>
  </div>

  <div class="card">
    <h2>2. Daftar Endpoint API</h2>
    <table>
      <thead>
        <tr><th>Method</th><th>Path</th><th>Keterangan</th></tr>
      </thead>
      <tbody>
        <tr><td><code>POST</code></td><td><code>/auth/login</code></td><td>Login Web UI (<code>{"key":"..."}</code>) — set cookie <code>HttpOnly</code></td></tr>
        <tr><td><code>POST</code></td><td><code>/auth/logout</code></td><td>Hapus sesi login Web UI</td></tr>
        <tr><td><code>GET</code></td><td><code>/accounts</code></td><td>Daftar akun terdaftar (master melihat semua, account token hanya miliknya)</td></tr>
        <tr><td><code>POST</code></td><td><code>/accounts</code></td><td>Buat akun baru (master only): <code>{"id":"cs_toko","label":"CS Toko"}</code></td></tr>
        <tr><td><code>POST</code></td><td><code>/accounts/token</code></td><td>Buat / rotasi <code>account_token</code> (master only)</td></tr>
        <tr><td><code>DELETE</code></td><td><code>/accounts?account_id=...</code></td><td>Hapus akun non-default (master only)</td></tr>
        <tr><td><code>GET</code></td><td><code>/status</code></td><td>Status koneksi, <code>account_id</code>, <code>account_jid</code>, QR, pairing code, webhook, riwayat, filter grup</td></tr>
        <tr><td><code>POST</code></td><td><code>/pair</code></td><td>Minta kode pairing 8 karakter: <code>{"phone":"08123456789"}</code></td></tr>
        <tr><td><code>POST</code></td><td><code>/webhook</code></td><td>Set / nonaktifkan webhook eksternal</td></tr>
        <tr><td><code>GET/DELETE</code></td><td><code>/webhook/internal</code></td><td>Baca / bersihkan buffer webhook internal (maks 50 pesan di RAM)</td></tr>
        <tr><td><code>POST</code></td><td><code>/webhook/internal/toggle</code></td><td>Switch ON/OFF webhook internal: <code>{"enabled":true}</code></td></tr>
        <tr><td><code>GET/POST</code></td><td><code>/settings/groups</code></td><td>Filter grup yang didengar (<code>all</code> / <code>allowlist</code> / <code>none</code>)</td></tr>
        <tr><td><code>GET</code></td><td><code>/groups</code></td><td>Daftar grup WA yang diikuti akun aktif</td></tr>
        <tr><td><code>GET</code></td><td><code>/messages</code></td><td>Riwayat teks 7&times;24 jam (query: <code>chat</code>, <code>limit</code> maks 200)</td></tr>
        <tr><td><code>POST</code></td><td><code>/send</code></td><td>Kirim teks; opsional <code>reply_to</code> (otomatis reply jika ID ada di riwayat 7&times;24 jam, jika tidak ditemukan dikirim sebagai pesan biasa dengan <code>"replied":false</code>)</td></tr>
        <tr><td><code>POST</code></td><td><code>/delete/everyone</code></td><td>Hapus untuk semua orang (revoke); cukup <code>message_id</code> bila di riwayat</td></tr>
        <tr><td><code>POST</code></td><td><code>/delete/me</code></td><td>Hapus untuk saya (app state sync); cukup <code>message_id</code> bila di riwayat</td></tr>
        <tr><td><code>POST</code></td><td><code>/logout</code></td><td>Logout sesi WhatsApp akun aktif</td></tr>
      </tbody>
    </table>
  </div>

  <div class="card">
    <h2>3. Contoh Request API</h2>
    <p><strong>Kirim pesan memakai <code>account_token</code>:</strong></p>
    <pre><code class="ex">curl -X POST {{HOST}}/send \
  -H "Authorization: Bearer wa_acc_xxxxxxxx" \
  -H "Content-Type: application/json" \
  -d '{"to":"08123456789","text":"Halo dari akun CS"}'</code></pre>
    <p><strong>Kirim pesan memakai master key + <code>X-Account-ID</code>:</strong></p>
    <pre><code class="ex">curl -X POST {{HOST}}/send \
  -H "Authorization: Bearer &lt;API_KEY&gt;" \
  -H "X-Account-ID: default" \
  -H "Content-Type: application/json" \
  -d '{"reply_to":"3EB0...","text":"Siap, lanjut!"}'</code></pre>
    <p><strong>Buat akun baru (master only):</strong></p>
    <pre><code class="ex">curl -X POST {{HOST}}/accounts \
  -H "Authorization: Bearer &lt;API_KEY&gt;" \
  -H "Content-Type: application/json" \
  -d '{"id":"cs_toko","label":"CS Toko"}'</code></pre>
  </div>

  <div class="card">
    <h2>4. Environment Variables (Railway)</h2>
    <table>
      <thead>
        <tr><th>Variabel</th><th>Wajib</th><th>Keterangan</th></tr>
      </thead>
      <tbody>
        <tr><td><code>API_KEY</code></td><td>Ya*</td><td>Kunci master default (kompatibel penuh dengan deploy lama).</td></tr>
        <tr><td><code>MASTER_API_KEY</code></td><td>Tidak</td><td>Opsional, menimpa <code>API_KEY</code> sebagai master key bila diisi.</td></tr>
        <tr><td><code>MAX_ACCOUNTS</code></td><td>Tidak</td><td>Batas jumlah akun maksimum (default <code>5</code>).</td></tr>
        <tr><td><code>DB_PATH</code></td><td>Tidak</td><td>Lokasi <code>session.db</code> (default <code>/data/session.db</code>).</td></tr>
        <tr><td><code>HISTORY_TTL_HOURS</code></td><td>Tidak</td><td>Lama simpan riwayat teks (default <code>168</code> = 7&times;24 jam; <code>0</code> = nonaktif).</td></tr>
        <tr><td><code>WEBHOOK_URL</code></td><td>Tidak</td><td>Webhook eksternal awal akun <code>default</code>.</td></tr>
        <tr><td><code>WEBHOOK_INTERNAL</code></td><td>Tidak</td><td><code>true</code>/<code>false</code> webhook internal awal akun <code>default</code>.</td></tr>
        <tr><td><code>ALLOWED_GROUPS</code></td><td>Tidak</td><td>Filter grup awal akun <code>default</code> (<code>all</code> / <code>none</code> / daftar JID).</td></tr>
        <tr><td><code>DEVICE_NAME</code></td><td>Tidak</td><td>Nama perangkat default (default <code>Chrome (Linux)</code>).</td></tr>
        <tr><td><code>DEVICE_PLATFORM</code></td><td>Tidak</td><td>Icon platform: <code>CHROME</code>, <code>DESKTOP</code>, <code>FIREFOX</code>, <code>SAFARI</code>, <code>EDGE</code>, <code>OPERA</code>, <code>IPAD</code>, <code>ANDROID_TABLET</code>.</td></tr>
      </tbody>
    </table>
  </div>  <div class="card">
    <h2>5. Webhook &amp; Pengambilan Data</h2>
    <p>Setiap akun punya pengaturan webhook sendiri: satu buffer internal dan satu URL eksternal per akun. Pesan antar akun tidak tercampur. Yang dipakai bersama hanya antrean dan worker pengirim webhook eksternal.</p>
    <ul><li>Webhook internal: maks. 50 pesan terbaru per akun, terbaru di urutan pertama</li><li>Webhook eksternal: dikirim via POST ke URL Anda</li><li>Riwayat (/messages): maks. 200 per permintaan</li><li>Internal: RAM, hilang saat restart/redeploy atau saat dimatikan</li><li>Eksternal: tidak disimpan gateway; 3x percobaan lalu dibuang</li><li>Riwayat: SQLite, default 168 jam</li></ul>
    <p><strong>Ambil pesan webhook internal:</strong></p>
    <pre><code class="ex">curl -H &quot;Authorization: Bearer &lt;account_token&gt;&quot; {{HOST}}/webhook/internal

# dengan master key, sebutkan akunnya
curl -H &quot;Authorization: Bearer &lt;API_KEY&gt;&quot; -H &quot;X-Account-ID: cs_toko&quot; {{HOST}}/webhook/internal</code></pre>
    <p><strong>Bentuk data:</strong></p>
    <pre><code>{
  &quot;account_id&quot;: &quot;cs_toko&quot;,
  &quot;account_jid&quot;: &quot;628111@s.whatsapp.net&quot;,
  &quot;id&quot;: &quot;3EB0XXXX&quot;,
  &quot;from&quot;: &quot;628222@s.whatsapp.net&quot;,
  &quot;chat&quot;: &quot;628222@s.whatsapp.net&quot;,
  &quot;sender_name&quot;: &quot;Budi&quot;,
  &quot;is_group&quot;: false,
  &quot;text&quot;: &quot;Halo&quot;,
  &quot;timestamp&quot;: &quot;2027-01-02T07:00:00Z&quot;
}</code></pre>
    <p><strong>Kontrol dan riwayat:</strong></p>
    <pre><code class="ex"># aktifkan webhook internal
curl -X POST {{HOST}}/webhook/internal/toggle -H &quot;Authorization: Bearer &lt;account_token&gt;&quot; -H &quot;Content-Type: application/json&quot; -d &#x27;{&quot;enabled&quot;:true}&#x27;
# kosongkan buffer
curl -X DELETE -H &quot;Authorization: Bearer &lt;account_token&gt;&quot; {{HOST}}/webhook/internal
# set webhook eksternal (&quot;&quot; untuk mematikan)
curl -X POST {{HOST}}/webhook -H &quot;Authorization: Bearer &lt;account_token&gt;&quot; -H &quot;Content-Type: application/json&quot; -d &#x27;{&quot;url&quot;:&quot;https://server-anda/wa&quot;}&#x27;
# riwayat tersimpan
curl -H &quot;Authorization: Bearer &lt;account_token&gt;&quot; &quot;{{HOST}}/messages?chat=628123456789&amp;limit=100&quot;</code></pre>
    <ul><li>Webhook hanya memuat pesan teks masuk. Grup mengikuti filter grup akun.</li><li>GET /webhook/internal tidak menghapus data. Gunakan id untuk menghindari proses ganda.</li><li>Polling harus lebih cepat daripada masuknya 50 pesan; jika tidak, pesan lama tertimpa.</li><li>Endpoint eksternal sebaiknya membalas 2xx segera (batas 10 detik) lalu memproses di belakang layar. Request tidak ditandatangani, jadi pakai URL HTTPS yang sulit ditebak.</li><li>Tanpa X-Account-ID, master key memakai akun default.</li></ul>
  </div>

    <script>
    const origin = window.location.origin;
    document.getElementById('host').textContent = origin;
    document.querySelectorAll('.ex').forEach(el => {
      el.textContent = el.textContent.replaceAll('{{HOST}}', origin);
    });
  </script>
</body>
</html>
`