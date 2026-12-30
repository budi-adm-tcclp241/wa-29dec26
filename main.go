package main

import (
	"bytes"
	"context"
	"crypto/subtle"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/skip2/go-qrcode"
	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/proto/waCompanionReg"
	"go.mau.fi/whatsmeow/proto/waE2E"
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
	webhookWorkers  = 2
	watchdogEvery   = 30 * time.Second
	watchdogAfter   = 2 * time.Minute
)

var nonDigits = regexp.MustCompile(`\D`)

type webhookJob struct {
	url     string
	payload WebhookPayload
}

type Gateway struct {
	initMu              sync.Mutex
	mu                  sync.RWMutex
	container           *sqlstore.Container
	client              *whatsmeow.Client
	deviceName          string
	pairClient          whatsmeow.PairClientType
	status              string
	qrBase64            string
	pairCode            string
	lastError           string
	webhookURL          string
	webhookFile         string
	httpClient          *http.Client
	webhookCh           chan webhookJob
	restartingQR        bool
	permanentDisconnect bool
	downSince           time.Time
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

	webhookFile := filepath.Join(filepath.Dir(dbPath), "webhook.txt")
	webhookURL := strings.TrimSpace(os.Getenv("WEBHOOK_URL"))
	if webhookURL == "" {
		if b, err := os.ReadFile(webhookFile); err == nil {
			webhookURL = strings.TrimSpace(string(b))
		}
	}

	gw := &Gateway{
		container:   container,
		deviceName:  deviceName,
		pairClient:  pairClient,
		status:      "initializing",
		webhookURL:  webhookURL,
		webhookFile: webhookFile,
		httpClient:  &http.Client{Timeout: 10 * time.Second},
		webhookCh:   make(chan webhookJob, webhookQueueCap),
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	for i := 0; i < webhookWorkers; i++ {
		go gw.webhookWorker(ctx)
	}

	if err := gw.initClient(ctx); err != nil {
		log.Fatalf("gagal inisialisasi whatsmeow: %v", err)
	}

	go gw.watchdogLoop(ctx)

	mux := http.NewServeMux()
	mux.HandleFunc("/", gw.handleUI)
	mux.HandleFunc("/status", gw.handleStatus)
	mux.HandleFunc("/pair", gw.handlePair)
	mux.HandleFunc("/webhook", gw.handleWebhook)
	mux.HandleFunc("/groups", gw.handleGroups)
	mux.HandleFunc("/send", gw.handleSend)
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
		text := extractText(evt.Message)
		if text == "" {
			return
		}
		g.mu.RLock()
		hook := g.webhookURL
		cli := g.client
		g.mu.RUnlock()
		if hook == "" {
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

		payload := WebhookPayload{
			ID:         evt.Info.ID,
			From:       fromJID.ToNonAD().String(),
			Chat:       chatJID.ToNonAD().String(),
			SenderName: evt.Info.PushName,
			IsGroup:    evt.Info.IsGroup,
			Text:       text,
			Timestamp:  evt.Info.Timestamp.UTC().Format(time.RFC3339),
		}

		select {
		case g.webhookCh <- webhookJob{url: hook, payload: payload}:
		default:
			log.Printf("antrean webhook penuh, pesan %s dijatuhkan", payload.ID)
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
		"status":      st,
		"connected":   loggedIn,
		"jid":         jid,
		"qr_base64":   qr,
		"pair_code":   pair,
		"last_error":  lastErr,
		"webhook_url": hook,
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
	g.mu.Lock()
	g.webhookURL = url
	g.mu.Unlock()
	writeJSON(w, http.StatusOK, map[string]string{"webhook_url": url})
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
		To   string `json:"to"`
		Text string `json:"text"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "JSON tidak valid"})
		return
	}
	if strings.TrimSpace(req.Text) == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "pesan teks tidak boleh kosong"})
		return
	}
	jid, err := parseTargetJID(req.To)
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

	resp, err := cli.SendMessage(r.Context(), jid, &waE2E.Message{
		Conversation: proto.String(req.Text),
	})
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]interface{}{
		"ok":        true,
		"id":        resp.ID,
		"to":        jid.String(),
		"timestamp": resp.Timestamp.UTC().Format(time.RFC3339),
	})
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
    .row { display: flex; align-items: center; justify-content: space-between; gap: 10px; flex-wrap: wrap; }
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
        <button id="logoutBtn" class="small danger hidden" onclick="doLogout()">Logout</button>
      </div>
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
    <h2>Webhook Pesan Masuk (Teks Saja)</h2>
    <input id="webhook" placeholder="https://example.com/webhook" />
    <button class="sec" onclick="saveWebhook()">Simpan Webhook</button>
    <div id="hookMsg" class="msg"></div>
  </div>

  <div class="card">
    <h2>Kirim Pesan Teks (Personal / Grup)</h2>
    <input id="to" placeholder="08123456789 atau 1203630xxxx@g.us" />
    <textarea id="text" placeholder="Tulis pesan teks..."></textarea>
    <button onclick="sendMsg()">Kirim Pesan</button>
    <button class="sec" onclick="loadGroups()">Muat Daftar Grup</button>
    <div id="sendMsgRes" class="msg"></div>
    <div id="groupsList"></div>
  </div>

  <script>
    let hookLoaded = false;
    async function refresh() {
      try {
        const res = await fetch('/status');
        const d = await res.json();
        const badge = document.getElementById('badge');
        const pairCard = document.getElementById('pairCard');
        const logoutBtn = document.getElementById('logoutBtn');
        const jid = document.getElementById('jid');
        const topErr = document.getElementById('topErr');
        topErr.textContent = d.last_error || '';
        if (!hookLoaded) {
          document.getElementById('webhook').value = d.webhook_url || '';
          hookLoaded = true;
        }
        if (d.status === 'connected') {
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
    }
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
    async function saveWebhook() {
      const url = document.getElementById('webhook').value.trim();
      const msg = document.getElementById('hookMsg');
      const res = await fetch('/webhook', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ url })
      });
      const d = await res.json();
      if (res.ok) {
        msg.className = 'msg oktxt';
        msg.textContent = url ? 'Webhook disimpan.' : 'Webhook dikosongkan.';
      } else {
        msg.className = 'msg err';
        msg.textContent = d.error || 'Gagal menyimpan webhook.';
      }
    }
    async function sendMsg() {
      const to = document.getElementById('to').value.trim();
      const text = document.getElementById('text').value;
      const out = document.getElementById('sendMsgRes');
      out.className = 'msg';
      out.textContent = 'Mengirim...';
      const res = await fetch('/send', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ to, text })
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
    setInterval(refresh, 2500);
  </script>
</body>
</html>
`
