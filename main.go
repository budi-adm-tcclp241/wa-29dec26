package main

import (
	"bytes"
	"context"
	"crypto/subtle"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"regexp"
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
	maxBodyBytes    = 64 << 10 // 64 KB
	webhookQueueCap = 100
	webhookWorkers     = 2
	internalWebhookCap = 50
	watchdogEvery   = 30 * time.Second
	watchdogAfter          = 2 * time.Minute
	defaultHistoryTTLHours = 168 // 7x24 jam
	historyPruneEvery      = 1 * time.Hour
)

var nonDigits = regexp.MustCompile(`\D`)

type webhookJob struct {
	url     string
	payload WebhookPayload
}

type Gateway struct {
	initMu              sync.Mutex
	mu                  sync.RWMutex
	appCtx              context.Context
	container           *sqlstore.Container
	client              *whatsmeow.Client
	deviceName          string
	pairClient          whatsmeow.PairClientType
	status              string
	qrBase64            string
	pairCode            string
	lastError           string
	webhookURL             string
	webhookFile            string
	internalWebhookEnabled bool
	internalWebhookFile    string
	internalWebhookBuf     []WebhookPayload
	msgDB                  *sql.DB
	historyTTL             time.Duration
	groupFilterFile        string
	groupListenMode        string              // "all", "allowlist", "none"
	allowedGroups          map[string]struct{}
	httpClient             *http.Client
	webhookCh              chan webhookJob
	webhookStarted         bool
	restartingQR        bool
	permanentDisconnect bool
	downSince           time.Time
}

type GroupFilterConfig struct {
	Mode   string   `json:"mode"`
	Groups []string `json:"groups"`
}

type StoredMessage struct {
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
	ID         string `json:"id"`
	From       string `json:"from"`
	Chat       string `json:"chat"`
	SenderName string `json:"sender_name"`
	IsGroup    bool   `json:"is_group"`
	Text       string `json:"text"`
	Timestamp  string `json:"timestamp"`
}

func resolveDevicePlatform(raw string) (waCompanionReg.DeviceProps_PlatformType, whatsmeow.PairClientType, string) {
	switch strings.ToUpper(strings.TrimSpace(raw)) {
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

func main() {
	apiKey := strings.TrimSpace(os.Getenv("API_KEY"))
	if apiKey == "" {
		log.Fatal("API_KEY wajib diisi (Basic Auth untuk melindungi semua endpoint). Server menolak start.")
	}

	if os.Getenv("RAILWAY_ENVIRONMENT") != "" && os.Getenv("RAILWAY_VOLUME_MOUNT_PATH") == "" {
		log.Println("PERINGATAN: RAILWAY_VOLUME_MOUNT_PATH kosong! Pastikan Railway Volume terpasang di /data agar sesi tidak hilang saat redeploy.")
	}

	deviceName := envOr("DEVICE_NAME", "Chrome (Linux)")
	platformType, pairClient, platformLabel := resolveDevicePlatform(os.Getenv("DEVICE_PLATFORM"))
	store.SetOSInfo(deviceName, store.GetWAVersion())
	store.DeviceProps.PlatformType = platformType.Enum()
	log.Printf("Identitas perangkat: %q (platform: %s)", deviceName, platformLabel)

	port := envOr("PORT", "8080")
	dbPath := envOr("DB_PATH", defaultDBPath())

	if err := os.MkdirAll(filepath.Dir(dbPath), 0o755); err != nil {
		log.Fatalf("gagal membuat folder db: %v", err)
	}

	dsn := fmt.Sprintf("file:%s?_pragma=foreign_keys(1)&_pragma=busy_timeout(10000)&_pragma=journal_mode(WAL)", dbPath)
	dbLog := waLog.Stdout("DB", "WARN", true)
	container, err := sqlstore.New(context.Background(), "sqlite", dsn, dbLog)
	if err != nil {
		log.Fatalf("gagal membuka sqlite sesi: %v", err)
	}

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
		msgDBPath := filepath.Join(filepath.Dir(dbPath), "messages.db")
		var err error
		msgDB, err = openHistoryDB(msgDBPath)
		if err != nil {
			log.Printf("PERINGATAN: gagal membuka messages.db (%v); riwayat 7x24 jam dinonaktifkan", err)
		} else {
			defer msgDB.Close()
			log.Printf("Riwayat teks aktif: %d jam (%s)", historyTTLHours, msgDBPath)
		}
	} else {
		log.Println("Riwayat teks nonaktif (HISTORY_TTL_HOURS=0)")
	}

	webhookFile := filepath.Join(filepath.Dir(dbPath), "webhook.txt")
	webhookURL := strings.TrimSpace(os.Getenv("WEBHOOK_URL"))
	if webhookURL == "" {
		if b, err := os.ReadFile(webhookFile); err == nil {
			webhookURL = strings.TrimSpace(string(b))
		}
	}

	groupFilterFile := filepath.Join(filepath.Dir(dbPath), "group_filter.json")
	groupMode, allowedGroups := loadGroupFilter(groupFilterFile, os.Getenv("ALLOWED_GROUPS"))
	log.Printf("Filter grup: mode=%s, jumlah_allowlist=%d", groupMode, len(allowedGroups))

	internalWebhookFile := filepath.Join(filepath.Dir(dbPath), "webhook_internal.txt")
	internalWebhookEnabled := false
	if v := strings.TrimSpace(strings.ToLower(os.Getenv("WEBHOOK_INTERNAL"))); v != "" {
		internalWebhookEnabled = v == "1" || v == "true" || v == "on" || v == "yes"
	} else if b, err := os.ReadFile(internalWebhookFile); err == nil {
		s := strings.TrimSpace(strings.ToLower(string(b)))
		internalWebhookEnabled = s == "1" || s == "true" || s == "on"
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	gw := &Gateway{
		appCtx:      ctx,
		container:   container,
		deviceName:  deviceName,
		pairClient:  pairClient,
		status:      "initializing",
		webhookURL:             webhookURL,
		webhookFile:            webhookFile,
		internalWebhookEnabled: internalWebhookEnabled,
		internalWebhookFile:    internalWebhookFile,
		msgDB:                  msgDB,
		historyTTL:             historyTTL,
		groupFilterFile:        groupFilterFile,
		groupListenMode:        groupMode,
		allowedGroups:          allowedGroups,
		httpClient:  &http.Client{Timeout: 10 * time.Second},
	}

	// Lazy: worker webhook hanya dijalankan bila webhook URL benar-benar diisi
	if webhookURL != "" {
		gw.ensureWebhookWorkers()
		log.Printf("Webhook eksternal aktif: %s", webhookURL)
	} else {
		log.Println("Webhook eksternal nonaktif (URL kosong — worker tidak dijalankan)")
	}
	if internalWebhookEnabled {
		log.Printf("Webhook internal aktif (buffer RAM maks %d pesan)", internalWebhookCap)
	} else {
		log.Println("Webhook internal nonaktif (default OFF untuk hemat RAM)")
	}

	if err := gw.initClient(ctx); err != nil {
		log.Fatalf("gagal inisialisasi whatsmeow: %v", err)
	}

	go gw.watchdogLoop(ctx)
	if msgDB != nil && historyTTL > 0 {
		gw.pruneMessages()
		go gw.historyPruneLoop(ctx)
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/", gw.handleUI)
	mux.HandleFunc("/doc", gw.handleDoc)
	mux.HandleFunc("/status", gw.handleStatus)
	mux.HandleFunc("/pair", gw.handlePair)
	mux.HandleFunc("/webhook", gw.handleWebhook)
	mux.HandleFunc("/webhook/internal", gw.handleInternalWebhook)
	mux.HandleFunc("/webhook/internal/toggle", gw.handleInternalWebhookToggle)
	mux.HandleFunc("/groups", gw.handleGroups)
	mux.HandleFunc("/messages", gw.handleMessages)
	mux.HandleFunc("/settings/groups", gw.handleGroupSettings)
	mux.HandleFunc("/send", gw.handleSend)
	mux.HandleFunc("/delete/everyone", gw.handleDeleteEveryone)
	mux.HandleFunc("/delete/me", gw.handleDeleteMe)
	mux.HandleFunc("/logout", gw.handleLogout)

	srv := &http.Server{
		Addr:              "0.0.0.0:" + port,
		Handler:           authMiddleware(apiKey, mux),
		ReadHeaderTimeout: 10 * time.Second,
	}

	go func() {
		log.Printf("wa-29dec26 berjalan di http://0.0.0.0:%s (db: %s)", port, dbPath)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("http server error: %v", err)
		}
	}()

	stop := make(chan os.Signal, 1)
	signal.Notify(stop, syscall.SIGINT, syscall.SIGTERM)
	<-stop

	log.Println("mematikan server dengan aman...")
	cancel()
	gw.mu.RLock()
	cli := gw.client
	gw.mu.RUnlock()
	if cli != nil {
		cli.Disconnect()
	}
	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer shutdownCancel()
	_ = srv.Shutdown(shutdownCtx)
}

func (g *Gateway) ensureWebhookWorkers() {
	g.mu.Lock()
	if g.webhookStarted {
		g.mu.Unlock()
		return
	}
	g.webhookCh = make(chan webhookJob, webhookQueueCap)
	g.webhookStarted = true
	ctx := g.appCtx
	g.mu.Unlock()

	for i := 0; i < webhookWorkers; i++ {
		go g.webhookWorker(ctx)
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
	id TEXT PRIMARY KEY,
	chat TEXT NOT NULL,
	sender TEXT NOT NULL,
	sender_name TEXT NOT NULL DEFAULT '',
	from_me INTEGER NOT NULL DEFAULT 0,
	is_group INTEGER NOT NULL DEFAULT 0,
	text TEXT NOT NULL,
	ts INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_messages_ts ON messages(ts);
CREATE INDEX IF NOT EXISTS idx_messages_chat_ts ON messages(chat, ts);
`
	if _, err := db.Exec(schema); err != nil {
		_ = db.Close()
		return nil, err
	}
	return db, nil
}

func (g *Gateway) saveMessage(m StoredMessage) {
	if g.msgDB == nil || m.ID == "" || m.Text == "" {
		return
	}
	fromMeInt := 0
	if m.FromMe {
		fromMeInt = 1
	}
	isGroupInt := 0
	if m.IsGroup {
		isGroupInt = 1
	}
	_, err := g.msgDB.Exec(
		`INSERT OR REPLACE INTO messages (id, chat, sender, sender_name, from_me, is_group, text, ts) VALUES (?, ?, ?, ?, ?, ?, ?, ?)`,
		m.ID, m.Chat, m.Sender, m.SenderName, fromMeInt, isGroupInt, m.Text, m.Timestamp,
	)
	if err != nil {
		log.Printf("gagal menyimpan riwayat pesan %s: %v", m.ID, err)
	}
}

func (g *Gateway) getMessage(id string) (StoredMessage, bool) {
	var m StoredMessage
	if g.msgDB == nil || id == "" {
		return m, false
	}
	var fromMeInt, isGroupInt int
	err := g.msgDB.QueryRow(
		`SELECT id, chat, sender, sender_name, from_me, is_group, text, ts FROM messages WHERE id = ?`,
		id,
	).Scan(&m.ID, &m.Chat, &m.Sender, &m.SenderName, &fromMeInt, &isGroupInt, &m.Text, &m.Timestamp)
	if err != nil {
		return m, false
	}
	m.FromMe = fromMeInt != 0
	m.IsGroup = isGroupInt != 0
	return m, true
}

func (g *Gateway) pruneMessages() {
	if g.msgDB == nil || g.historyTTL <= 0 {
		return
	}
	cutoff := time.Now().Add(-g.historyTTL).Unix()
	_, err := g.msgDB.Exec(`DELETE FROM messages WHERE ts < ?`, cutoff)
	if err != nil {
		log.Printf("gagal membersihkan riwayat lama: %v", err)
	}
}

func (g *Gateway) historyPruneLoop(ctx context.Context) {
	ticker := time.NewTicker(historyPruneEvery)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			g.pruneMessages()
		}
	}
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

func loadGroupFilter(path, envVal string) (string, map[string]struct{}) {
	e := strings.TrimSpace(envVal)
	if e != "" {
		low := strings.ToLower(e)
		switch low {
		case "all":
			return "all", make(map[string]struct{})
		case "none":
			return "none", make(map[string]struct{})
		default:
			groups := normalizeGroupList(strings.Split(e, ","))
			return "allowlist", makeGroupSet(groups)
		}
	}
	if b, err := os.ReadFile(path); err == nil {
		var cfg GroupFilterConfig
		if err := json.Unmarshal(b, &cfg); err == nil {
			mode := strings.ToLower(strings.TrimSpace(cfg.Mode))
			if mode != "all" && mode != "allowlist" && mode != "none" {
				mode = "all"
			}
			groups := normalizeGroupList(cfg.Groups)
			return mode, makeGroupSet(groups)
		}
	}
	return "all", make(map[string]struct{})
}

func (g *Gateway) isGroupAllowed(chat types.JID) bool {
	jidStr := chat.ToNonAD().String()
	g.mu.RLock()
	mode := g.groupListenMode
	_, ok := g.allowedGroups[jidStr]
	g.mu.RUnlock()
	switch mode {
	case "none":
		return false
	case "allowlist":
		return ok
	default:
		return true
	}
}

func authMiddleware(key string, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, p, _ := r.BasicAuth()
		if subtle.ConstantTimeCompare([]byte(p), []byte(key)) != 1 {
			w.Header().Set("WWW-Authenticate", `Basic realm="wa"`)
			http.Error(w, "unauthorized", http.StatusUnauthorized)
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
		next.ServeHTTP(w, r)
	})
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

func (g *Gateway) initClient(ctx context.Context) error {
	g.initMu.Lock()
	defer g.initMu.Unlock()

	deviceStore, err := g.container.GetFirstDevice(ctx)
	if err != nil {
		return err
	}

	cli := whatsmeow.NewClient(deviceStore, waLog.Stdout("WA", "WARN", true))
	cli.InitialAutoReconnect = true
	cli.ManualHistorySyncDownload = true
	cli.AddEventHandler(g.handleEvent)

	g.mu.Lock()
	oldCli := g.client
	g.client = cli
	g.qrBase64 = ""
	g.pairCode = ""
	g.lastError = ""
	g.restartingQR = false
	g.permanentDisconnect = false
	g.downSince = time.Time{}
	g.mu.Unlock()

	if oldCli != nil {
		oldCli.Disconnect()
	}

	if cli.Store.ID == nil {
		g.setStatus("pairing")
		go g.startQRFlow(cli)
	} else {
		g.setStatus("connecting")
		go func() {
			if err := cli.Connect(); err != nil {
				log.Printf("gagal connect saat startup (InitialAutoReconnect aktif): %v", err)
				g.setError("gagal connect: " + err.Error())
				g.setStatus("reconnecting")
			}
		}()
	}
	return nil
}

func (g *Gateway) watchdogLoop(ctx context.Context) {
	ticker := time.NewTicker(watchdogEvery)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			g.mu.Lock()
			cli := g.client
			perm := g.permanentDisconnect
			hasSession := cli != nil && cli.Store != nil && cli.Store.ID != nil
			loggedIn := cli != nil && cli.IsLoggedIn()

			if !hasSession || loggedIn || perm {
				g.downSince = time.Time{}
				g.mu.Unlock()
				continue
			}

			if g.downSince.IsZero() {
				g.downSince = time.Now()
				g.mu.Unlock()
				continue
			}

			elapsed := time.Since(g.downSince)
			if elapsed >= watchdogAfter {
				g.downSince = time.Now()
				g.status = "reconnecting"
				g.mu.Unlock()
				log.Printf("watchdog: sesi belum login selama %s, mencoba reconnect ulang...", elapsed.Round(time.Second))
				cli.Disconnect()
				if err := cli.Connect(); err != nil {
					log.Printf("watchdog reconnect gagal: %v", err)
					g.setError("watchdog reconnect gagal: " + err.Error())
				}
				continue
			}
			g.mu.Unlock()
		}
	}
}

func (g *Gateway) scheduleQRRestart(cli *whatsmeow.Client, delay time.Duration, errMsg string) {
	g.mu.Lock()
	shouldRestart := g.client == cli && (cli.Store == nil || cli.Store.ID == nil) && !g.restartingQR
	if shouldRestart {
		g.qrBase64 = ""
		g.pairCode = ""
		g.restartingQR = true
		if errMsg != "" {
			g.lastError = errMsg
		}
	}
	g.mu.Unlock()

	if !shouldRestart {
		return
	}

	cli.Disconnect()
	time.Sleep(delay)

	if err := g.initClient(context.Background()); err != nil {
		log.Printf("gagal restart QR flow: %v", err)
		g.setError("gagal restart QR flow: " + err.Error())
		go func() {
			time.Sleep(5 * time.Second)
			g.mu.Lock()
			if g.client == cli {
				g.restartingQR = false
			}
			g.mu.Unlock()
			g.scheduleQRRestart(cli, 2*time.Second, "")
		}()
	}
}

func (g *Gateway) startQRFlow(cli *whatsmeow.Client) {
	qrChan, err := cli.GetQRChannel(context.Background())
	if err != nil {
		g.scheduleQRRestart(cli, 5*time.Second, "gagal membuka QR channel: "+err.Error())
		return
	}
	if err := cli.Connect(); err != nil {
		g.scheduleQRRestart(cli, 5*time.Second, "gagal connect saat pairing: "+err.Error())
		return
	}

	for evt := range qrChan {
		switch evt.Event {
		case "code":
			png, err := qrcode.Encode(evt.Code, qrcode.Medium, 280)
			if err != nil {
				continue
			}
			g.mu.Lock()
			if g.client == cli && g.status != "connected" {
				g.qrBase64 = base64.StdEncoding.EncodeToString(png)
				g.status = "pairing"
				g.lastError = ""
			}
			g.mu.Unlock()
		case "success":
			g.mu.Lock()
			if g.client == cli {
				g.qrBase64 = ""
				g.pairCode = ""
				g.status = "connected"
				g.lastError = ""
				g.permanentDisconnect = false
				g.downSince = time.Time{}
			}
			g.mu.Unlock()
			return
		case whatsmeow.QRChannelEventPasskeyRequest:
			msg := "akun ini meminta autentikasi passkey yang belum didukung UI web; silakan nonaktifkan/cek opsi login lain atau hubungi admin"
			log.Printf("QR event passkey-request diterima")
			g.mu.Lock()
			if g.client == cli {
				g.qrBase64 = ""
				g.lastError = msg
				g.status = "pairing"
			}
			g.mu.Unlock()
		case "timeout":
			g.scheduleQRRestart(cli, 2*time.Second, "")
			return
		default:
			errMsg := fmt.Sprintf("QR event: %s", evt.Event)
			if evt.Error != nil {
				errMsg = fmt.Sprintf("QR error (%s): %v", evt.Event, evt.Error)
			}
			log.Println(errMsg)
			g.scheduleQRRestart(cli, 5*time.Second, errMsg)
			return
		}
	}
}

func (g *Gateway) handleEvent(raw interface{}) {
	switch evt := raw.(type) {
	case *events.Connected:
		g.mu.Lock()
		g.status = "connected"
		g.qrBase64 = ""
		g.pairCode = ""
		g.lastError = ""
		g.permanentDisconnect = false
		g.downSince = time.Time{}
		g.mu.Unlock()
		log.Println("WhatsApp terhubung")

	case *events.PairSuccess:
		g.mu.Lock()
		g.status = "connected"
		g.qrBase64 = ""
		g.pairCode = ""
		g.lastError = ""
		g.permanentDisconnect = false
		g.downSince = time.Time{}
		g.mu.Unlock()
		log.Printf("Pairing berhasil sebagai %s", evt.ID.String())

	case *events.Disconnected:
		g.mu.Lock()
		if !g.permanentDisconnect && g.status == "connected" {
			g.status = "reconnecting"
		}
		if g.downSince.IsZero() {
			g.downSince = time.Now()
		}
		g.mu.Unlock()
		log.Println("Koneksi terputus, menunggu reconnect otomatis...")

	case *events.LoggedOut:
		log.Printf("Sesi logout dari perangkat: %v", evt.Reason)
		g.mu.Lock()
		cli := g.client
		g.status = "pairing"
		g.qrBase64 = ""
		g.pairCode = ""
		g.permanentDisconnect = false
		g.lastError = "Sesi dikeluarkan dari perangkat: " + evt.Reason.String()
		g.mu.Unlock()
		go func() {
			if cli != nil && cli.Store != nil {
				if err := cli.Store.Delete(context.Background()); err != nil {
					log.Printf("gagal menghapus store sesi: %v", err)
				}
				cli.Disconnect()
			}
			time.Sleep(1 * time.Second)
			if err := g.initClient(context.Background()); err != nil {
				log.Printf("gagal initClient ulang setelah logout: %v", err)
				g.setError("gagal init ulang: " + err.Error())
			}
		}()

	case events.PermanentDisconnect:
		desc := evt.PermanentDisconnectDescription()
		log.Printf("Putus permanen: %s", desc)
		g.mu.Lock()
		g.permanentDisconnect = true
		g.status = "disconnected"
		g.lastError = desc
		g.mu.Unlock()

	case *events.Message:
		if evt.Info.IsFromMe {
			return
		}
		chatServer := evt.Info.Chat.Server
		if chatServer != types.DefaultUserServer && chatServer != types.GroupServer && chatServer != types.HiddenUserServer {
			return
		}
		if evt.Info.IsGroup && !g.isGroupAllowed(evt.Info.Chat) {
			return
		}
		g.mu.RLock()
		hook := g.webhookURL
		internalOn := g.internalWebhookEnabled
		cli := g.client
		ch := g.webhookCh
		g.mu.RUnlock()
		hasDB := g.msgDB != nil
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
			g.saveMessage(StoredMessage{
				ID:         evt.Info.ID,
				Chat:       chatJID.ToNonAD().String(),
				Sender:     fromJID.ToNonAD().String(),
				SenderName: evt.Info.PushName,
				FromMe:     evt.Info.IsFromMe,
				IsGroup:    evt.Info.IsGroup,
				Text:       text,
				Timestamp:  evt.Info.Timestamp.Unix(),
			})
		}

		if !internalOn && (hook == "" || ch == nil) {
			return
		}

		payload := WebhookPayload{
			ID:         evt.Info.ID,
			From:       fromJID.ToNonAD().String(),
			Chat:       chatJID.ToNonAD().String(),
			SenderName: evt.Info.PushName,
			IsGroup:    evt.Info.IsGroup,
			Text:       text,
			Timestamp:  evt.Info.Timestamp.UTC().Format(time.RFC3339),
		}

		if internalOn {
			g.pushInternalWebhook(payload)
		}

		if hook != "" && ch != nil {
			select {
			case ch <- webhookJob{url: hook, payload: payload}:
			default:
				log.Printf("antrean webhook penuh, pesan %s dijatuhkan", payload.ID)
			}
		}
	}
}

func (g *Gateway) pushInternalWebhook(payload WebhookPayload) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if !g.internalWebhookEnabled {
		return
	}
	if len(g.internalWebhookBuf) >= internalWebhookCap {
		copy(g.internalWebhookBuf, g.internalWebhookBuf[1:])
		g.internalWebhookBuf[len(g.internalWebhookBuf)-1] = payload
		return
	}
	g.internalWebhookBuf = append(g.internalWebhookBuf, payload)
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
	if t := msg.GetConversation(); t != "" {
		return t
	}
	if ext := msg.GetExtendedTextMessage(); ext != nil {
		return ext.GetText()
	}
	return ""
}

func (g *Gateway) webhookWorker(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case job := <-g.webhookCh:
			g.deliverWebhook(job.url, job.payload)
		}
	}
}

func (g *Gateway) deliverWebhook(url string, payload WebhookPayload) {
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
			log.Printf("webhook request error: %v", err)
			return
		}
		req.Header.Set("Content-Type", "application/json")
		resp, err := g.httpClient.Do(req)
		if err != nil {
			lastErr = err
			log.Printf("webhook percobaan %d gagal (%s): %v", attempt+1, payload.ID, err)
			continue
		}
		_ = resp.Body.Close()
		if resp.StatusCode >= 200 && resp.StatusCode < 300 {
			return
		}
		lastErr = fmt.Errorf("HTTP %d", resp.StatusCode)
		log.Printf("webhook percobaan %d status non-2xx (%s): %d", attempt+1, payload.ID, resp.StatusCode)
	}
	log.Printf("webhook gagal permanen setelah 3 percobaan (%s): %v", payload.ID, lastErr)
}

func (g *Gateway) setStatus(s string) {
	g.mu.Lock()
	g.status = s
	g.mu.Unlock()
}

func (g *Gateway) setError(msg string) {
	g.mu.Lock()
	g.lastError = msg
	g.mu.Unlock()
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
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func (g *Gateway) handleStatus(w http.ResponseWriter, _ *http.Request) {
	g.mu.RLock()
	cli := g.client
	st := g.status
	qr := g.qrBase64
	pair := g.pairCode
	lastErr := g.lastError
	hook := g.webhookURL
	internalOn := g.internalWebhookEnabled
	internalCount := len(g.internalWebhookBuf)
	perm := g.permanentDisconnect
	g.mu.RUnlock()

	jid := ""
	loggedIn := false
	if cli != nil {
		loggedIn = cli.IsLoggedIn()
		if cli.Store != nil && cli.Store.ID != nil {
			jid = cli.Store.ID.ToNonAD().String()
		}
	}
	if perm {
		st = "disconnected"
	} else if loggedIn {
		st = "connected"
	} else if st == "connected" {
		st = "reconnecting"
	}

	writeJSON(w, http.StatusOK, map[string]interface{}{
		"status":         st,
		"connected":      loggedIn,
		"jid":            jid,
		"qr_base64":      qr,
		"pair_code":      pair,
		"last_error":     lastErr,
		"webhook_url":              hook,
		"webhook_active":           hook != "",
		"webhook_internal_enabled": internalOn,
		"webhook_internal_count":   internalCount,
		"webhook_internal_limit":   internalWebhookCap,
		"history_enabled":          g.msgDB != nil,
		"history_ttl_hours":        int(g.historyTTL / time.Hour),
		"group_listen_mode":        g.getGroupListenMode(),
		"allowed_groups_count":     g.getAllowedGroupsCount(),
	})
}

func (g *Gateway) handlePair(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "gunakan POST"})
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
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "masukkan nomor HP yang valid (contoh 08123456789 atau 628123456789)"})
		return
	}

	g.mu.RLock()
	cli := g.client
	devName := g.deviceName
	pairCli := g.pairClient
	g.mu.RUnlock()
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
		g.setError(err.Error())
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}

	g.mu.Lock()
	g.pairCode = code
	g.lastError = ""
	g.mu.Unlock()
	writeJSON(w, http.StatusOK, map[string]string{"pair_code": code})
}

func (g *Gateway) handleWebhook(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "gunakan POST"})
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
	g.mu.RLock()
	webhookFile := g.webhookFile
	g.mu.RUnlock()

	if err := os.WriteFile(webhookFile, []byte(url), 0o600); err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "gagal menyimpan webhook: " + err.Error()})
		return
	}
	if url != "" {
		g.ensureWebhookWorkers()
	}
	g.mu.Lock()
	g.webhookURL = url
	g.mu.Unlock()
	writeJSON(w, http.StatusOK, map[string]interface{}{
		"webhook_url":    url,
		"webhook_active": url != "",
	})
}

func (g *Gateway) handleInternalWebhook(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodGet:
		g.mu.RLock()
		enabled := g.internalWebhookEnabled
		n := len(g.internalWebhookBuf)
		items := make([]WebhookPayload, n)
		// Terbaru di urutan pertama
		for i := 0; i < n; i++ {
			items[i] = g.internalWebhookBuf[n-1-i]
		}
		g.mu.RUnlock()
		writeJSON(w, http.StatusOK, map[string]interface{}{
			"enabled": enabled,
			"count":   n,
			"limit":   internalWebhookCap,
			"items":   items,
		})
	case http.MethodDelete:
		g.mu.Lock()
		g.internalWebhookBuf = nil
		enabled := g.internalWebhookEnabled
		g.mu.Unlock()
		writeJSON(w, http.StatusOK, map[string]interface{}{
			"enabled": enabled,
			"count":   0,
			"limit":   internalWebhookCap,
		})
	default:
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "gunakan GET atau DELETE"})
	}
}

func (g *Gateway) handleInternalWebhookToggle(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "gunakan POST"})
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
	g.mu.RLock()
	file := g.internalWebhookFile
	g.mu.RUnlock()
	val := "0"
	if req.Enabled {
		val = "1"
	}
	if err := os.WriteFile(file, []byte(val), 0o600); err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "gagal menyimpan status webhook internal: " + err.Error()})
		return
	}
	g.mu.Lock()
	g.internalWebhookEnabled = req.Enabled
	if !req.Enabled {
		g.internalWebhookBuf = nil
	}
	count := len(g.internalWebhookBuf)
	g.mu.Unlock()
	writeJSON(w, http.StatusOK, map[string]interface{}{
		"enabled": req.Enabled,
		"count":   count,
		"limit":   internalWebhookCap,
	})
}

func (g *Gateway) handleGroups(w http.ResponseWriter, r *http.Request) {
	g.mu.RLock()
	cli := g.client
	g.mu.RUnlock()
	if cli == nil || !cli.IsLoggedIn() || cli.Store.ID == nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "WA belum terhubung"})
		return
	}
	groups, err := cli.GetJoinedGroups(r.Context())
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	type groupItem struct {
		JID  string `json:"jid"`
		Name string `json:"name"`
	}
	out := make([]groupItem, 0, len(groups))
	for _, gr := range groups {
		out = append(out, groupItem{JID: gr.JID.String(), Name: gr.Name})
	}
	writeJSON(w, http.StatusOK, map[string]interface{}{"groups": out})
}

func (g *Gateway) handleSend(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "gunakan POST"})
		return
	}
	r.Body = http.MaxBytesReader(w, r.Body, maxBodyBytes)
	var req struct {
		To          string `json:"to"`
		Text        string `json:"text"`
		ReplyTo     string `json:"reply_to"`
		ReplySender string `json:"reply_sender"`
		ReplyText   string `json:"reply_text"`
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
	replySender := strings.TrimSpace(req.ReplySender)
	replyText := req.ReplyText
	toRaw := strings.TrimSpace(req.To)
	if replyID != "" {
		if saved, ok := g.getMessage(replyID); ok {
			if toRaw == "" {
				toRaw = saved.Chat
			}
			if replySender == "" {
				replySender = saved.Sender
			}
			if replyText == "" {
				replyText = saved.Text
			}
		}
	}
	jid, err := parseTargetJID(toRaw)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}

	g.mu.RLock()
	cli := g.client
	g.mu.RUnlock()
	if cli == nil || !cli.IsLoggedIn() || cli.Store.ID == nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "WA belum terhubung"})
		return
	}

	var msg *waE2E.Message
	if replyID != "" {
		ctxInfo := &waE2E.ContextInfo{
			StanzaID: proto.String(replyID),
		}
		if replySender != "" {
			senderJID, err := parseTargetJID(replySender)
			if err != nil {
				writeJSON(w, http.StatusBadRequest, map[string]string{"error": "reply_sender tidak valid: " + err.Error()})
				return
			}
			ctxInfo.Participant = proto.String(senderJID.ToNonAD().String())
		} else if jid.Server == types.DefaultUserServer || jid.Server == types.HiddenUserServer {
			ctxInfo.Participant = proto.String(jid.ToNonAD().String())
		}
		if replyText != "" {
			ctxInfo.QuotedMessage = &waE2E.Message{
				Conversation: proto.String(replyText),
			}
		}
		msg = &waE2E.Message{
			ExtendedTextMessage: &waE2E.ExtendedTextMessage{
				Text:        proto.String(req.Text),
				ContextInfo: ctxInfo,
			},
		}
	} else {
		msg = &waE2E.Message{
			Conversation: proto.String(req.Text),
		}
	}

	resp, err := cli.SendMessage(r.Context(), jid, msg)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	selfJID := cli.Store.ID.ToNonAD().String()
	g.saveMessage(StoredMessage{
		ID:        resp.ID,
		Chat:      jid.ToNonAD().String(),
		Sender:    selfJID,
		FromMe:    true,
		IsGroup:   jid.Server == types.GroupServer,
		Text:      req.Text,
		Timestamp: resp.Timestamp.Unix(),
	})
	writeJSON(w, http.StatusOK, map[string]interface{}{
		"ok":        true,
		"id":        resp.ID,
		"to":        jid.String(),
		"timestamp": resp.Timestamp.UTC().Format(time.RFC3339),
	})
}

func (g *Gateway) handleDeleteEveryone(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "gunakan POST"})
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
	if saved, ok := g.getMessage(msgID); ok {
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

	g.mu.RLock()
	cli := g.client
	g.mu.RUnlock()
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
		"mode":              "everyone",
		"id":                resp.ID,
		"target_message_id": msgID,
		"to":                chatJID.String(),
		"timestamp":         resp.Timestamp.UTC().Format(time.RFC3339),
	})
}

func (g *Gateway) handleDeleteMe(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "gunakan POST"})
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
	if saved, ok := g.getMessage(msgID); ok {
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

	g.mu.RLock()
	cli := g.client
	g.mu.RUnlock()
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
		"mode":              "me",
		"target_message_id": msgID,
		"to":                chatJID.String(),
		"from_me":           fromMe,
	})
}

func (g *Gateway) handleMessages(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "gunakan GET"})
		return
	}
	if g.msgDB == nil {
		writeJSON(w, http.StatusOK, map[string]interface{}{
			"enabled":   false,
			"ttl_hours": 0,
			"count":     0,
			"items":     []StoredMessage{},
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
	var (
		rows *sql.Rows
		err  error
	)
	if chatFilter != "" {
		if jid, jerr := parseTargetJID(chatFilter); jerr == nil {
			chatFilter = jid.ToNonAD().String()
		}
		rows, err = g.msgDB.Query(
			`SELECT id, chat, sender, sender_name, from_me, is_group, text, ts FROM messages WHERE chat = ? ORDER BY ts DESC LIMIT ?`,
			chatFilter, limit,
		)
	} else {
		rows, err = g.msgDB.Query(
			`SELECT id, chat, sender, sender_name, from_me, is_group, text, ts FROM messages ORDER BY ts DESC LIMIT ?`,
			limit,
		)
	}
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	defer rows.Close()
	items := make([]StoredMessage, 0, limit)
	for rows.Next() {
		var m StoredMessage
		var fromMeInt, isGroupInt int
		if scanErr := rows.Scan(&m.ID, &m.Chat, &m.Sender, &m.SenderName, &fromMeInt, &isGroupInt, &m.Text, &m.Timestamp); scanErr != nil {
			continue
		}
		m.FromMe = fromMeInt != 0
		m.IsGroup = isGroupInt != 0
		items = append(items, m)
	}
	writeJSON(w, http.StatusOK, map[string]interface{}{
		"enabled":   true,
		"ttl_hours": int(g.historyTTL / time.Hour),
		"count":     len(items),
		"items":     items,
	})
}

func (g *Gateway) getGroupListenMode() string {
	g.mu.RLock()
	defer g.mu.RUnlock()
	return g.groupListenMode
}

func (g *Gateway) getAllowedGroupsCount() int {
	g.mu.RLock()
	defer g.mu.RUnlock()
	return len(g.allowedGroups)
}

func (g *Gateway) handleGroupSettings(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodGet:
		g.mu.RLock()
		mode := g.groupListenMode
		groups := make([]string, 0, len(g.allowedGroups))
		for jid := range g.allowedGroups {
			groups = append(groups, jid)
		}
		g.mu.RUnlock()
		writeJSON(w, http.StatusOK, GroupFilterConfig{
			Mode:   mode,
			Groups: groups,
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
		payload := GroupFilterConfig{Mode: mode, Groups: groups}
		data, err := json.MarshalIndent(payload, "", "  ")
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
			return
		}
		g.mu.RLock()
		file := g.groupFilterFile
		g.mu.RUnlock()
		if err := os.WriteFile(file, data, 0o600); err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "gagal menyimpan filter grup: " + err.Error()})
			return
		}
		g.mu.Lock()
		g.groupListenMode = mode
		g.allowedGroups = makeGroupSet(groups)
		g.mu.Unlock()
		writeJSON(w, http.StatusOK, payload)
	default:
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "gunakan GET atau POST"})
	}
}

func (g *Gateway) handleLogout(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "gunakan POST"})
		return
	}
	g.mu.RLock()
	cli := g.client
	g.mu.RUnlock()

	warning := ""
	if cli != nil {
		if cli.IsLoggedIn() && cli.Store.ID != nil {
			if err := cli.Logout(r.Context()); err != nil {
				warning = "gagal memberi tahu server WhatsApp saat logout (" + err.Error() + "); hapus perangkat secara manual di HP bila masih tercantum"
				log.Println(warning)
			}
		} else if cli.Store.ID != nil {
			warning = "logout dilakukan saat offline; hapus perangkat secara manual di HP bila masih tercantum"
		}
		cli.Disconnect()
		if cli.Store != nil {
			if err := cli.Store.Delete(context.Background()); err != nil {
				writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "gagal menghapus sesi lokal: " + err.Error()})
				return
			}
		}
	}
	if err := g.initClient(context.Background()); err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	res := map[string]interface{}{"ok": true}
	if warning != "" {
		res["warning"] = warning
	}
	writeJSON(w, http.StatusOK, res)
}

func (g *Gateway) handleUI(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	_, _ = w.Write([]byte(indexHTML))
}

func (g *Gateway) handleDoc(w http.ResponseWriter, _ *http.Request) {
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
    :root { color-scheme: light; }
    * { box-sizing: border-box; }
    body { font-family: system-ui, -apple-system, sans-serif; max-width: 560px; margin: 28px auto; padding: 0 16px; background: #f6f7f9; color: #181a1f; }
    .card { background: #fff; border: 1px solid #e3e6eb; border-radius: 12px; padding: 18px; margin-bottom: 14px; }
    h1 { font-size: 20px; margin: 0 0 6px; }
    h2 { font-size: 15px; margin: 0 0 10px; }
    a { color: #2563eb; text-decoration: none; }
    a:hover { text-decoration: underline; }
    .row { display: flex; align-items: center; justify-content: space-between; gap: 10px; flex-wrap: wrap; }
    .btn-row { display: flex; gap: 8px; margin-top: 10px; }
    .btn-row button { margin-top: 0; }
    .badge { display: inline-block; padding: 4px 10px; border-radius: 999px; font-size: 12px; font-weight: 600; background: #e8ecf2; }
    .badge.ok { background: #d9f7e5; color: #0f6b36; }
    .badge.warn { background: #fff2cc; color: #7a5200; }
    .badge.err { background: #fee2e2; color: #b91c1c; }
    input, textarea, button { width: 100%; font: inherit; font-size: 14px; padding: 9px 11px; border-radius: 8px; border: 1px solid #cfd5de; margin-top: 6px; }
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
  </style>
</head>
<body>
  <div class="card">
    <div class="row">
      <div>
        <h1>WA Gateway Slim</h1>
        <div id="jid" class="muted">Memuat status...</div>
      </div>
      <div class="row">
        <span id="badge" class="badge">...</span>
        <button class="small sec" onclick="refresh()">Refresh</button>
        <button id="logoutBtn" class="small danger hidden" onclick="doLogout()">Logout</button>
      </div>
    </div>
    <div class="row" style="margin-top:8px;">
      <div id="pollInfo" class="muted"></div>
      <a href="/doc" class="muted">Dokumentasi (/doc)</a>
    </div>
    <div id="topErr" class="msg err"></div>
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
    <div id="pairMsg" class="msg"></div>
  </div>

  <div class="card">
    <div class="row">
      <h2 style="margin:0;">Webhook Pesan Masuk (Teks Saja)</h2>
      <span id="hookBadge" class="badge">Nonaktif</span>
    </div>
    <input id="webhook" placeholder="Kosongkan untuk menonaktifkan webhook" />
    <div class="btn-row">
      <button class="sec" onclick="saveWebhook(false)">Simpan &amp; Aktifkan</button>
      <button class="sec" onclick="saveWebhook(true)">Nonaktifkan</button>
    </div>
    <div id="hookMsg" class="msg"></div>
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
    <div id="internalMsg" class="msg"></div>
    <div id="internalList"></div>
  </div>

  <div class="card">
    <div class="row">
      <h2 style="margin:0;">Pengaturan Grup yang Didengar</h2>
      <span id="grpModeBadge" class="badge">all</span>
    </div>
    <p class="muted">Saring grup yang diproses agar grup trafik tinggi tidak membebani riwayat DB maupun webhook. Pengecekan dilakukan sebelum teks/webhook diproses.</p>
    <select id="grpMode" style="width:100%;font:inherit;font-size:14px;padding:9px 11px;border-radius:8px;border:1px solid #cfd5de;margin-top:6px;">
      <option value="all">Semua Grup (all)</option>
      <option value="allowlist">Hanya Grup Terpilih (allowlist)</option>
      <option value="none">Tidak Ada Grup / Personal Saja (none)</option>
    </select>
    <textarea id="grpAllowlist" placeholder="Satu JID grup per baris, contoh: 1203630xxxxxxxxx@g.us"></textarea>
    <div class="btn-row">
      <button onclick="saveGroupFilter()">Simpan Filter Grup</button>
      <button class="sec" onclick="pickGroups()">Pilih dari Daftar Grup</button>
    </div>
    <div id="grpFilterMsg" class="msg"></div>
    <div id="grpPicker"></div>
  </div>

  <div class="card">
    <h2>Kirim Pesan Teks (Personal / Grup)</h2>
    <input id="to" placeholder="08123456789 atau 1203630xxxx@g.us" />
    <textarea id="text" placeholder="Tulis pesan teks..."></textarea>
    <details style="margin-top:8px;">
      <summary class="muted" style="cursor:pointer;margin-top:0;">Opsi Reply (opsional)</summary>
      <input id="replyTo" placeholder="ID pesan yang dibalas (reply_to)" />
      <input id="replySender" placeholder="JID/nomor pengirim asli (wajib di grup utk pesan org lain)" />
      <input id="replyText" placeholder="Cuplikan teks yang dibalas (opsional)" />
    </details>
    <button onclick="sendMsg()">Kirim Pesan</button>
    <button class="sec" onclick="loadGroups()">Muat Daftar Grup</button>
    <div id="sendMsgRes" class="msg"></div>
    <div id="groupsList"></div>
  </div>

  <div class="card">
    <h2>Hapus Pesan</h2>
    <input id="delTo" placeholder="Chat tujuan: 08123456789 atau 1203630xxxx@g.us" />
    <input id="delMsgId" placeholder="ID pesan (message_id)" />
    <input id="delSender" placeholder="Pengirim asli (opsional, untuk grup pesan orang lain)" />
    <label class="muted" style="display:flex;align-items:center;gap:6px;margin-top:8px;cursor:pointer;">
      <input id="delFromMe" type="checkbox" checked style="width:auto;margin:0;" />
      Pesan milik saya sendiri (<code>from_me</code>, khusus Hapus untuk Saya)
    </label>
    <div class="btn-row">
      <button class="sec" onclick="deleteMsg('me')">Hapus untuk Saya</button>
      <button class="danger" onclick="deleteMsg('everyone')">Hapus untuk Semua</button>
    </div>
    <div id="delMsgRes" class="msg"></div>
  </div>

  <script>
    let hookLoaded = false;
    let grpLoaded = false;
    let pollTimer = null;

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
      const sw = document.getElementById('internalSwitch');
      const ib = document.getElementById('internalBadge');
      const info = document.getElementById('internalInfo');
      sw.checked = !!enabled;
      ib.textContent = enabled ? 'Aktif' : 'Nonaktif';
      ib.className = enabled ? 'badge ok' : 'badge';
      info.textContent = 'Buffer RAM maks ' + (limit || 50) + ' pesan (' + (count || 0) + '/' + (limit || 50) + ')';
    }

    async function refresh() {
      let isConnected = false;
      try {
        const res = await fetch('/status');
        const d = await res.json();
        const badge = document.getElementById('badge');
        const pairCard = document.getElementById('pairCard');
        const logoutBtn = document.getElementById('logoutBtn');
        const jid = document.getElementById('jid');
        const topErr = document.getElementById('topErr');
        topErr.textContent = d.last_error || '';
        updateHookBadge(!!d.webhook_active);
        updateInternalUI(!!d.webhook_internal_enabled, d.webhook_internal_count || 0, d.webhook_internal_limit || 50);
        if (d.group_listen_mode) {
          const mb = document.getElementById('grpModeBadge');
          mb.textContent = d.group_listen_mode === 'allowlist'
            ? 'allowlist (' + (d.allowed_groups_count || 0) + ')'
            : d.group_listen_mode;
          mb.className = d.group_listen_mode === 'all' ? 'badge' : 'badge ok';
        }
        if (!grpLoaded) {
          loadGroupFilter();
          grpLoaded = true;
        }
        if (!hookLoaded) {
          document.getElementById('webhook').value = d.webhook_url || '';
          hookLoaded = true;
        }
        if (d.status === 'connected') {
          isConnected = true;
          badge.textContent = 'Terhubung';
          badge.className = 'badge ok';
          jid.textContent = d.jid ? ('Akun: ' + d.jid) : 'Terhubung';
          pairCard.classList.add('hidden');
          logoutBtn.classList.remove('hidden');
        } else if (d.status === 'disconnected') {
          badge.textContent = 'Terputus';
          badge.className = 'badge err';
          jid.textContent = d.jid ? ('Sesi: ' + d.jid) : 'Koneksi terputus';
          pairCard.classList.toggle('hidden', !!d.jid);
          logoutBtn.classList.toggle('hidden', !d.jid);
        } else {
          badge.textContent = d.status === 'reconnecting' ? 'Menyambung ulang...' : 'Belum terhubung';
          badge.className = 'badge warn';
          jid.textContent = d.jid ? ('Sesi: ' + d.jid) : 'Silakan scan QR atau pakai nomor HP';
          pairCard.classList.toggle('hidden', !!d.jid);
          logoutBtn.classList.toggle('hidden', !d.jid);
          const qrBox = document.getElementById('qrBox');
          if (d.qr_base64) {
            qrBox.innerHTML = '<img alt="QR Code" src="data:image/png;base64,' + d.qr_base64 + '" /><div class="muted">Scan dari WhatsApp → Perangkat Tertaut</div>';
          } else {
            qrBox.textContent = 'Menunggu QR code dari WhatsApp...';
          }
          const pc = document.getElementById('pairCode');
          if (d.pair_code) {
            pc.textContent = d.pair_code;
            pc.classList.remove('hidden');
          } else {
            pc.classList.add('hidden');
          }
        }
      } catch (e) {}
      scheduleNext(isConnected);
    }

    document.addEventListener('visibilitychange', () => {
      if (!document.hidden) refresh();
      else if (pollTimer) clearTimeout(pollTimer);
    });

    async function requestPair() {
      const phone = document.getElementById('phone').value.trim();
      const msg = document.getElementById('pairMsg');
      msg.className = 'msg';
      msg.textContent = 'Meminta kode...';
      const res = await fetch('/pair', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ phone })
      });
      const d = await res.json();
      if (!res.ok) {
        msg.className = 'msg err';
        msg.textContent = d.error || 'Gagal';
        return;
      }
      msg.className = 'msg oktxt';
      msg.textContent = 'Masukkan kode di atas ke WhatsApp → Perangkat Tertaut → Tautkan dengan nomor telepon.';
      refresh();
    }

    async function saveWebhook(disable) {
      const input = document.getElementById('webhook');
      const url = disable ? '' : input.value.trim();
      const msg = document.getElementById('hookMsg');
      const res = await fetch('/webhook', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ url })
      });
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
      msg.className = 'msg';
      msg.textContent = 'Menyimpan...';
      try {
        const res = await fetch('/webhook/internal/toggle', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({ enabled })
        });
        const d = await res.json();
        if (res.ok) {
          updateInternalUI(!!d.enabled, d.count || 0, d.limit || 50);
          if (!d.enabled) document.getElementById('internalList').innerHTML = '';
          msg.className = 'msg oktxt';
          msg.textContent = d.enabled ? 'Webhook internal diaktifkan.' : 'Webhook internal dinonaktifkan (buffer dikosongkan).';
        } else {
          document.getElementById('internalSwitch').checked = !enabled;
          msg.className = 'msg err';
          msg.textContent = d.error || 'Gagal mengubah status.';
        }
      } catch (e) {
        document.getElementById('internalSwitch').checked = !enabled;
        msg.className = 'msg err';
        msg.textContent = 'Gagal terhubung ke server.';
      }
    }

    async function loadInternalWebhook() {
      const msg = document.getElementById('internalMsg');
      const box = document.getElementById('internalList');
      box.innerHTML = '';
      try {
        const res = await fetch('/webhook/internal');
        const d = await res.json();
        if (!res.ok) {
          msg.className = 'msg err';
          msg.textContent = d.error || 'Gagal memuat pesan.';
          return;
        }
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
          meta.style.marginTop = '2px';
          meta.textContent = 'chat: ' + item.chat + ' | from: ' + item.from;
          const txt = document.createElement('div');
          txt.style.marginTop = '4px';
          txt.textContent = item.text;
          el.appendChild(hdr);
          el.appendChild(meta);
          el.appendChild(txt);
          box.appendChild(el);
        });
      } catch (e) {
        msg.className = 'msg err';
        msg.textContent = 'Gagal memuat pesan.';
      }
    }

    async function clearInternalWebhook() {
      const msg = document.getElementById('internalMsg');
      try {
        const res = await fetch('/webhook/internal', { method: 'DELETE' });
        const d = await res.json();
        if (res.ok) {
          updateInternalUI(!!d.enabled, 0, d.limit || 50);
          document.getElementById('internalList').innerHTML = '';
          msg.className = 'msg oktxt';
          msg.textContent = 'Buffer webhook internal dibersihkan.';
        } else {
          msg.className = 'msg err';
          msg.textContent = d.error || 'Gagal membersihkan buffer.';
        }
      } catch (e) {
        msg.className = 'msg err';
        msg.textContent = 'Gagal membersihkan buffer.';
      }
    }

    async function loadGroupFilter() {
      try {
        const res = await fetch('/settings/groups');
        const d = await res.json();
        if (!res.ok) return;
        document.getElementById('grpMode').value = d.mode || 'all';
        document.getElementById('grpAllowlist').value = (d.groups || []).join('\n');
      } catch (e) {}
    }

    async function saveGroupFilter() {
      const mode = document.getElementById('grpMode').value;
      const lines = document.getElementById('grpAllowlist').value.split('\n').map(s => s.trim()).filter(Boolean);
      const msg = document.getElementById('grpFilterMsg');
      msg.className = 'msg';
      msg.textContent = 'Menyimpan...';
      try {
        const res = await fetch('/settings/groups', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({ mode, groups: lines })
        });
        const d = await res.json();
        if (!res.ok) {
          msg.className = 'msg err';
          msg.textContent = d.error || 'Gagal menyimpan filter grup.';
          return;
        }
        document.getElementById('grpAllowlist').value = (d.groups || []).join('\n');
        const mb = document.getElementById('grpModeBadge');
        mb.textContent = d.mode === 'allowlist' ? 'allowlist (' + (d.groups || []).length + ')' : d.mode;
        mb.className = d.mode === 'all' ? 'badge' : 'badge ok';
        msg.className = 'msg oktxt';
        msg.textContent = 'Filter grup disimpan: mode ' + d.mode + ' (' + (d.groups || []).length + ' grup).';
      } catch (e) {
        msg.className = 'msg err';
        msg.textContent = 'Gagal terhubung ke server.';
      }
    }

    async function pickGroups() {
      const box = document.getElementById('grpPicker');
      box.innerHTML = '<div class="muted">Memuat daftar grup...</div>';
      try {
        const res = await fetch('/groups');
        const d = await res.json();
        if (!res.ok) {
          box.innerHTML = '<div class="msg err">' + (d.error || 'Gagal memuat grup') + '</div>';
          return;
        }
        const selected = new Set(document.getElementById('grpAllowlist').value.split('\n').map(s => s.trim()).filter(Boolean));
        box.innerHTML = '';
        if (!d.groups || !d.groups.length) {
          box.innerHTML = '<div class="muted">Tidak ada grup ditemukan.</div>';
          return;
        }
        d.groups.forEach(g => {
          const row = document.createElement('label');
          row.className = 'group-item';
          row.style.display = 'flex';
          row.style.alignItems = 'center';
          row.style.gap = '8px';
          const cb = document.createElement('input');
          cb.type = 'checkbox';
          cb.style.width = 'auto';
          cb.style.margin = '0';
          cb.checked = selected.has(g.jid);
          cb.onchange = () => {
            const cur = new Set(document.getElementById('grpAllowlist').value.split('\n').map(s => s.trim()).filter(Boolean));
            if (cb.checked) cur.add(g.jid); else cur.delete(g.jid);
            document.getElementById('grpAllowlist').value = Array.from(cur).join('\n');
          };
          const txt = document.createElement('span');
          txt.textContent = g.name + ' (' + g.jid + ')';
          row.appendChild(cb);
          row.appendChild(txt);
          box.appendChild(row);
        });
      } catch (e) {
        box.innerHTML = '<div class="msg err">Gagal memuat daftar grup.</div>';
      }
    }

    async function sendMsg() {
      const to = document.getElementById('to').value.trim();
      const text = document.getElementById('text').value;
      const reply_to = document.getElementById('replyTo').value.trim();
      const reply_sender = document.getElementById('replySender').value.trim();
      const reply_text = document.getElementById('replyText').value;
      const out = document.getElementById('sendMsgRes');
      out.className = 'msg';
      out.textContent = 'Mengirim...';
      const payload = { to, text };
      if (reply_to) payload.reply_to = reply_to;
      if (reply_sender) payload.reply_sender = reply_sender;
      if (reply_text) payload.reply_text = reply_text;
      const res = await fetch('/send', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(payload)
      });
      const d = await res.json();
      if (!res.ok) {
        out.className = 'msg err';
        out.textContent = d.error || 'Gagal kirim';
        return;
      }
      out.className = 'msg oktxt';
      out.textContent = 'Terkirim ke ' + d.to + ' (ID: ' + d.id + ')';
      document.getElementById('text').value = '';
    }

    async function deleteMsg(mode) {
      const to = document.getElementById('delTo').value.trim();
      const message_id = document.getElementById('delMsgId').value.trim();
      const sender = document.getElementById('delSender').value.trim();
      const from_me = document.getElementById('delFromMe').checked;
      const out = document.getElementById('delMsgRes');
      out.className = 'msg';
      out.textContent = 'Memproses...';
      const endpoint = mode === 'everyone' ? '/delete/everyone' : '/delete/me';
      const payload = mode === 'everyone'
        ? { to, message_id, sender }
        : { to, message_id, from_me, sender };
      try {
        const res = await fetch(endpoint, {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify(payload)
        });
        const d = await res.json();
        if (!res.ok) {
          out.className = 'msg err';
          out.textContent = d.error || 'Gagal menghapus pesan';
          return;
        }
        out.className = 'msg oktxt';
        out.textContent = mode === 'everyone'
          ? 'Berhasil hapus untuk semua orang (target: ' + d.target_message_id + ')'
          : 'Berhasil hapus untuk saya (target: ' + d.target_message_id + ')';
      } catch (e) {
        out.className = 'msg err';
        out.textContent = 'Gagal terhubung ke server.';
      }
    }

    async function loadGroups() {
      const box = document.getElementById('groupsList');
      box.innerHTML = '<div class="muted">Memuat grup...</div>';
      const res = await fetch('/groups');
      const d = await res.json();
      if (!res.ok) {
        box.innerHTML = '<div class="msg err">' + (d.error || 'Gagal memuat grup') + '</div>';
        return;
      }
      if (!d.groups.length) {
        box.innerHTML = '<div class="muted">Tidak ada grup ditemukan.</div>';
        return;
      }
      box.innerHTML = '<div class="muted">Klik grup untuk mengisi kolom tujuan:</div>';
      d.groups.forEach(g => {
        const div = document.createElement('div');
        div.className = 'group-item';
        div.textContent = g.name + ' (' + g.jid + ')';
        div.onclick = () => { document.getElementById('to').value = g.jid; };
        box.appendChild(div);
      });
    }

    async function doLogout() {
      if (!confirm('Logout dan hapus sesi saat ini?')) return;
      const res = await fetch('/logout', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' }
      });
      const d = await res.json();
      if (d.warning) {
        alert(d.warning);
      } else if (!res.ok) {
        alert(d.error || 'Gagal logout');
      }
      refresh();
    }

    refresh();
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
    body { font-family: system-ui, -apple-system, sans-serif; max-width: 720px; margin: 28px auto; padding: 0 16px; background: #f6f7f9; color: #181a1f; line-height: 1.55; }
    .card { background: #fff; border: 1px solid #e3e6eb; border-radius: 12px; padding: 20px; margin-bottom: 14px; }
    h1 { font-size: 22px; margin: 0 0 6px; }
    h2 { font-size: 16px; margin: 0 0 10px; }
    p, li { font-size: 14px; }
    ul, ol { padding-left: 20px; margin: 6px 0; }
    a { color: #2563eb; text-decoration: none; }
    a:hover { text-decoration: underline; }
    .row { display: flex; align-items: center; justify-content: space-between; gap: 10px; flex-wrap: wrap; }
    table { width: 100%; border-collapse: collapse; font-size: 13px; margin-top: 8px; }
    th, td { text-align: left; padding: 8px; border-bottom: 1px solid #e6e9ef; vertical-align: top; }
    th { background: #f6f7f9; }
    code { background: #f1f3f6; padding: 1px 5px; border-radius: 4px; font-size: 12.5px; }
    pre { background: #181a1f; color: #f3f4f6; padding: 12px; border-radius: 8px; overflow-x: auto; font-size: 12.5px; line-height: 1.45; }
    pre code { background: none; color: inherit; padding: 0; border-radius: 0; font-size: inherit; }
    .muted { font-size: 12px; color: #5b6472; }
  </style>
</head>
<body>
  <div class="card">
    <div class="row">
      <div>
        <h1>Dokumentasi WA Gateway Slim</h1>
        <div class="muted">Host aktif: <code id="host">...</code></div>
      </div>
      <a href="/">← Kembali ke Dashboard</a>
    </div>
  </div>

  <div class="card">
    <h2>1. Cara Penggunaan Cepat</h2>
    <ol>
      <li>Buka halaman utama (<code>/</code>), lalu login menggunakan Basic Auth (username bebas, password = nilai env <code>API_KEY</code>).</li>
      <li>Jika status <strong>Belum terhubung</strong>, scan <strong>QR Code</strong> atau masukkan nomor HP (<code>08...</code> atau <code>628...</code>) lalu tekan <strong>Minta Kode Pairing</strong>.</li>
      <li>Setelah <strong>Terhubung</strong>, gunakan form <strong>Kirim Pesan Teks</strong> untuk tes kirim ke nomor personal atau grup (klik <strong>Muat Daftar Grup</strong> untuk mengambil JID <code>@g.us</code>).</li>
      <li><em>Opsional:</em> gunakan <strong>Webhook Eksternal</strong> (URL tujuan) atau aktifkan switch <strong>Webhook Internal (Default)</strong> untuk menampung hingga 50 pesan teks masuk terbaru di RAM (tidak disimpan ke SQLite). Keduanya bisa aktif bersamaan atau dimatikan untuk menghemat resource.</li>
    </ol>
    <p class="muted">Dashboard otomatis memeriksa <code>/status</code> tiap 5 detik saat pairing, melambat menjadi tiap 30 detik saat sudah terhubung, dan berhenti sementara saat tab browser tidak aktif.</p>
  </div>

  <div class="card">
    <h2>2. Autentikasi &amp; Header</h2>
    <ul>
      <li>Semua endpoint (termasuk <code>/</code> dan <code>/doc</code>) memakai <strong>HTTP Basic Auth</strong>: username bebas (mis. <code>admin</code>), password = <code>API_KEY</code>.</li>
      <li>Semua request <code>POST</code> wajib mengirim header <code>Content-Type: application/json</code> (batas body 64 KB).</li>
    </ul>
  </div>

  <div class="card">
    <h2>3. Daftar Endpoint API</h2>
    <table>
      <thead>
        <tr><th>Method</th><th>Path</th><th>Keterangan</th></tr>
      </thead>
      <tbody>
        <tr><td><code>GET</code></td><td><code>/</code></td><td>Web UI (status, QR/pairing, webhook, kirim pesan, daftar grup)</td></tr>
        <tr><td><code>GET</code></td><td><code>/doc</code></td><td>Halaman dokumentasi ini</td></tr>
        <tr><td><code>GET</code></td><td><code>/status</code></td><td>Status koneksi, JID akun, QR base64, kode pairing, dan status webhook</td></tr>
        <tr><td><code>POST</code></td><td><code>/pair</code></td><td>Minta kode pairing 8 karakter: <code>{"phone":"08123456789"}</code></td></tr>
        <tr><td><code>POST</code></td><td><code>/webhook</code></td><td>Aktifkan / nonaktifkan webhook eksternal: <code>{"url":"https://..."}</code> atau <code>{"url":""}</code></td></tr>
        <tr><td><code>GET</code></td><td><code>/webhook/internal</code></td><td>Ambil status &amp; isi buffer webhook internal (maks 50 pesan terbaru di RAM)</td></tr>
        <tr><td><code>DELETE</code></td><td><code>/webhook/internal</code></td><td>Kosongkan buffer webhook internal</td></tr>
        <tr><td><code>POST</code></td><td><code>/webhook/internal/toggle</code></td><td>Switch ON/OFF webhook internal: <code>{"enabled":true}</code> atau <code>{"enabled":false}</code></td></tr>
        <tr><td><code>GET</code></td><td><code>/groups</code></td><td>Daftar grup WA yang diikuti (<code>name</code> dan <code>jid</code>)</td></tr>
        <tr><td><code>GET</code></td><td><code>/messages</code></td><td>Riwayat pesan teks 7&times;24 jam dari <code>messages.db</code> (query opsional: <code>chat</code>, <code>limit</code> maks 200)</td></tr>
        <tr><td><code>GET</code></td><td><code>/settings/groups</code></td><td>Baca mode &amp; allowlist grup yang didengar</td></tr>
        <tr><td><code>POST</code></td><td><code>/settings/groups</code></td><td>Atur filter grup: <code>{"mode":"allowlist","groups":["1203630...@g.us"]}</code> (<code>all</code> / <code>allowlist</code> / <code>none</code>)</td></tr>
        <tr><td><code>POST</code></td><td><code>/send</code></td><td>Kirim pesan teks (opsional <code>reply_to</code>, <code>reply_sender</code>, <code>reply_text</code> untuk reply)</td></tr>
        <tr><td><code>POST</code></td><td><code>/delete/everyone</code></td><td>Hapus pesan untuk semua orang (revoke)</td></tr>
        <tr><td><code>POST</code></td><td><code>/delete/me</code></td><td>Hapus pesan untuk saya sendiri (app state sync)</td></tr>
        <tr><td><code>POST</code></td><td><code>/logout</code></td><td>Logout &amp; reset sesi lokal (kembali ke pairing QR)</td></tr>
      </tbody>
    </table>
  </div>

  <div class="card">
    <h2>4. Contoh Request API</h2>
    <p><strong>Kirim pesan personal (format <code>08...</code> otomatis diubah ke <code>628...</code>):</strong></p>
    <pre><code class="ex">curl -u "admin:&lt;API_KEY&gt;" -X POST {{HOST}}/send \
  -H "Content-Type: application/json" \
  -d '{"to":"08123456789","text":"Halo dari WA Gateway"}'</code></pre>
    <p><strong>Kirim pesan ke grup:</strong></p>
    <pre><code class="ex">curl -u "admin:&lt;API_KEY&gt;" -X POST {{HOST}}/send \
  -H "Content-Type: application/json" \
  -d '{"to":"1203630xxxxxxxxx@g.us","text":"Halo grup!"}'</code></pre>
    <p><strong>Cek status koneksi:</strong></p>
    <pre><code class="ex">curl -u "admin:&lt;API_KEY&gt;" {{HOST}}/status</code></pre>
    <p><strong>Nonaktifkan webhook eksternal:</strong></p>
    <pre><code class="ex">curl -u "admin:&lt;API_KEY&gt;" -X POST {{HOST}}/webhook \
  -H "Content-Type: application/json" \
  -d '{"url":""}'</code></pre>
    <p><strong>Aktifkan / nonaktifkan webhook internal (switch):</strong></p>
    <pre><code class="ex">curl -u "admin:&lt;API_KEY&gt;" -X POST {{HOST}}/webhook/internal/toggle \
  -H "Content-Type: application/json" \
  -d '{"enabled":true}'</code></pre>
    <p><strong>Reply pesan teks (cukup <code>reply_to</code> — <code>to</code>, <code>reply_sender</code>, dan <code>reply_text</code> otomatis diisi dari riwayat 7&times;24 jam):</strong></p>
    <pre><code class="ex">curl -u "admin:&lt;API_KEY&gt;" -X POST {{HOST}}/send \
  -H "Content-Type: application/json" \
  -d '{"reply_to":"3EB0...","text":"Siap, lanjut!"}'</code></pre>
    <p><strong>Lihat riwayat teks 7&times;24 jam:</strong></p>
    <pre><code class="ex">curl -u "admin:&lt;API_KEY&gt;" "{{HOST}}/messages?limit=20"</code></pre>
    <p><strong>Hapus untuk semua orang (revoke):</strong></p>
    <pre><code class="ex">curl -u "admin:&lt;API_KEY&gt;" -X POST {{HOST}}/delete/everyone \
  -H "Content-Type: application/json" \
  -d '{"to":"08123456789","message_id":"3EB0..."}'</code></pre>
    <p><strong>Hapus untuk saya:</strong></p>
    <pre><code class="ex">curl -u "admin:&lt;API_KEY&gt;" -X POST {{HOST}}/delete/me \
  -H "Content-Type: application/json" \
  -d '{"to":"08123456789","message_id":"3EB0...","from_me":true}'</code></pre>
    <p><strong>Lihat pesan di webhook internal:</strong></p>
    <pre><code class="ex">curl -u "admin:&lt;API_KEY&gt;" {{HOST}}/webhook/internal</code></pre>
  </div>

  <div class="card">
    <h2>5. Format Payload Webhook Masuk</h2>
    <p>Hanya pesan teks chat pribadi &amp; grup yang diteruskan (gambar, stiker, status WA, dan newsletter diabaikan). Percobaan kirim ulang 3&times; (jeda 0s, 2s, 5s); status non-2xx dianggap gagal.</p>
    <pre><code>{
  "id": "3EB0...",
  "from": "628123456789@s.whatsapp.net",
  "chat": "1203630xxxxxxxxx@g.us",
  "sender_name": "Budi",
  "is_group": true,
  "text": "Halo",
  "timestamp": "2026-12-31T02:00:00Z"
}</code></pre>
    <p class="muted">Pada chat pribadi, <code>@lid</code> otomatis dipetakan ke nomor HP bila tersedia.</p>
  </div>

  <div class="card">
    <h2>6. Environment Variables (Railway)</h2>
    <table>
      <thead>
        <tr><th>Variabel</th><th>Wajib</th><th>Keterangan</th></tr>
      </thead>
      <tbody>
        <tr><td><code>API_KEY</code></td><td>Ya</td><td>Password Basic Auth. Server menolak start jika kosong.</td></tr>
        <tr><td><code>DB_PATH</code></td><td>Tidak</td><td>Lokasi SQLite sesi (default <code>/data/session.db</code> jika folder <code>/data</code> ada).</td></tr>
        <tr><td><code>PORT</code></td><td>Tidak</td><td>Port HTTP (default <code>8080</code>).</td></tr>
        <tr><td><code>WEBHOOK_URL</code></td><td>Tidak</td><td>URL webhook eksternal awal. Bila diisi, menimpa nilai dari Web UI tiap restart.</td></tr>
        <tr><td><code>WEBHOOK_INTERNAL</code></td><td>Tidak</td><td><code>true</code>/<code>false</code> untuk status awal webhook internal (default <code>false</code>, menimpa switch Web UI tiap restart).</td></tr>
        <tr><td><code>HISTORY_TTL_HOURS</code></td><td>Tidak</td><td>Lama simpan riwayat pesan teks di <code>messages.db</code> dalam jam (default <code>168</code> = 7&times;24 jam; <code>0</code> = nonaktif).</td></tr>
        <tr><td><code>ALLOWED_GROUPS</code></td><td>Tidak</td><td>Filter grup awal: <code>all</code>, <code>none</code>, atau daftar JID dipisah koma (menimpa pengaturan Web UI tiap restart).</td></tr>
        <tr><td><code>DEVICE_NAME</code></td><td>Tidak</td><td>Nama perangkat di <em>Perangkat Tertaut</em> (default <code>Chrome (Linux)</code>).</td></tr>
        <tr><td><code>DEVICE_PLATFORM</code></td><td>Tidak</td><td>Icon platform: <code>CHROME</code>, <code>DESKTOP</code>, <code>FIREFOX</code>, <code>SAFARI</code>, <code>EDGE</code>, <code>OPERA</code>, <code>IPAD</code>, atau <code>ANDROID_TABLET</code>.</td></tr>
      </tbody>
    </table>
    <p class="muted">Perubahan <code>DEVICE_NAME</code> / <code>DEVICE_PLATFORM</code> hanya berlaku untuk pairing baru.</p>
  </div>

  <div class="card">
    <h2>7. Rencana Mendatang (Belum Dieksekusi)</h2>
    <p>Untuk persiapan migrasi ke <strong>multiple persistent logins</strong> (multi-akun), rencananya setiap request API dan payload webhook akan diberi penanda akun eksplisit. Detail lengkap tersedia di <code>ROADMAP.md</code> pada repo.</p>
    <ul>
      <li><code>MASTER_API_KEY</code> untuk manajemen akun (<code>/accounts</code>) dan <code>account_token</code> unik per akun (<code>Authorization: Bearer &lt;token&gt;</code>) atau header <code>X-Account-ID</code>.</li>
      <li>Penambahan <code>account_id</code> dan <code>account_jid</code> pada setiap respons API dan payload webhook.</li>
      <li>Arsitektur multi-session memakai satu SQLite container (<code>container.GetAllDevices()</code>) dengan isolasi reconnect, watchdog, dan buffer webhook per akun.</li>
    </ul>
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
