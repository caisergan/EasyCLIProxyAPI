package integration

import (
	"bytes"
	"crypto/rand"
	"crypto/rsa"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"
)

const testModel = "gpt-5.6-terra"

func TestActualCoreABISessionAffinitySpread(t *testing.T) {
	core, library := os.Getenv("SPREAD_CORE"), os.Getenv("SPREAD_PLUGIN")
	if core == "" || library == "" {
		t.Skip("run ../test-host.sh to build and load the actual CLIProxyAPI v8.1.20 core ABI")
	}

	root := t.TempDir()
	t.Cleanup(func() {
		if destination := os.Getenv("SPREAD_LOG_DIR"); destination != "" {
			entries, _ := filepath.Glob(filepath.Join(root, "core-*.log"))
			for _, path := range entries {
				raw, err := os.ReadFile(path)
				if err == nil {
					mustWrite(t, filepath.Join(destination, filepath.Base(path)), raw)
				}
			}
		}
	})

	var mu sync.Mutex
	usedPercent := map[string]int{"a": 5, "b": 15, "c": 60} // remaining: a=95%, b=85%, c=40%
	failQuota := map[string]bool{}
	quotaCalls := map[string]int{}
	blocked := map[string]int{}
	selected := make(chan string, 256)

	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	template := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "chatgpt.com"},
		DNSNames:              []string{"chatgpt.com"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(24 * time.Hour),
		KeyUsage:              x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		IsCA:                  true,
		BasicConstraintsValid: true,
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	cert, err := tls.X509KeyPair(certPEM, pem.EncodeToMemory(&pem.Block{Type: "RSA PRIVATE KEY", Bytes: x509.MarshalPKCS1PrivateKey(key)}))
	if err != nil {
		t.Fatal(err)
	}
	certPath := filepath.Join(root, "ca.pem")
	mustWrite(t, certPath, certPEM)

	upstream := httptest.NewUnstartedServer(http.HandlerFunc(func(writer http.ResponseWriter, req *http.Request) {
		id := strings.TrimPrefix(req.Header.Get("Authorization"), "Bearer token-")
		if id != "a" && id != "b" && id != "c" {
			http.Error(writer, "unexpected test credential", http.StatusUnauthorized)
			return
		}
		if req.URL.Path == "/backend-api/wham/usage" {
			mu.Lock()
			quotaCalls[id]++
			used := usedPercent[id]
			shouldFail := failQuota[id]
			mu.Unlock()
			if shouldFail {
				http.Error(writer, "quota unavailable", http.StatusServiceUnavailable)
				return
			}
			allowed := used < 100
			reached := used >= 100
			writer.Header().Set("Content-Type", "application/json")
			fmt.Fprintf(
				writer,
				`{"rate_limit":{"allowed":%t,"limit_reached":%t,"primary_window":{"limit_window_seconds":18000,"used_percent":%d,"reset_at":%d},"secondary_window":{"limit_window_seconds":604800,"used_percent":%d,"reset_at":%d}}}`,
				allowed, reached, used, time.Now().Unix()+3600, used, time.Now().Unix()+86400,
			)
			return
		}
		if strings.HasSuffix(req.URL.Path, "/responses") {
			selected <- id
			writer.Header().Set("Content-Type", "text/event-stream")
			fmt.Fprintf(writer, "event: response.completed\ndata: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp_test\",\"object\":\"response\",\"status\":\"completed\",\"model\":%q,\"output\":[],\"usage\":{\"input_tokens\":1,\"output_tokens\":1,\"total_tokens\":2}}}\n\n", testModel)
			return
		}
		http.Error(writer, "unexpected upstream path", http.StatusNotFound)
	}))
	upstream.TLS = &tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS12}
	upstream.StartTLS()
	defer upstream.Close()

	var tunnelMu sync.Mutex
	var tunnels []net.Conn
	proxy := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, req *http.Request) {
		if req.Method != http.MethodConnect || req.Host != "chatgpt.com:443" {
			mu.Lock()
			blocked[req.Host]++
			mu.Unlock()
			http.Error(writer, "external network blocked", http.StatusBadGateway)
			return
		}
		remote, err := net.DialTimeout("tcp", upstream.Listener.Addr().String(), time.Second)
		if err != nil {
			http.Error(writer, "mock unavailable", http.StatusBadGateway)
			return
		}
		local, buffer, err := writer.(http.Hijacker).Hijack()
		if err != nil {
			_ = remote.Close()
			return
		}
		tunnelMu.Lock()
		tunnels = append(tunnels, local, remote)
		tunnelMu.Unlock()
		_, _ = buffer.WriteString("HTTP/1.1 200 Connection Established\r\n\r\n")
		_ = buffer.Flush()
		go func() { _, _ = io.Copy(remote, local); _ = remote.Close() }()
		go func() { _, _ = io.Copy(local, remote); _ = local.Close() }()
	}))
	defer proxy.Close()
	defer func() {
		tunnelMu.Lock()
		defer tunnelMu.Unlock()
		for _, conn := range tunnels {
			_ = conn.Close()
		}
	}()

	pluginDir := filepath.Join(root, "plugins", runtime.GOOS, runtime.GOARCH)
	if err := os.MkdirAll(pluginDir, 0700); err != nil {
		t.Fatal(err)
	}
	rawLib, err := os.ReadFile(library)
	if err != nil {
		t.Fatal(err)
	}
	mustWrite(t, filepath.Join(pluginDir, filepath.Base(library)), rawLib)

	authDir := filepath.Join(root, "auths")
	if err := os.Mkdir(authDir, 0700); err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"a", "b", "c"} {
		mustWrite(t, filepath.Join(authDir, id+".json"), []byte(fmt.Sprintf(
			`{"type":"codex","access_token":"token-%s","account_id":"%s","expired":"2099-01-01T00:00:00Z","plan_type":"pro"}`,
			id, id,
		)))
	}

	start := func(enabled bool) (string, func()) {
		listener, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		port := listener.Addr().(*net.TCPAddr).Port
		_ = listener.Close()

		config := fmt.Sprintf(`host: 127.0.0.1
port: %d
auth-dir: %q
api-keys: [test-key]
proxy-url: %q
request-retry: 0
routing:
  strategy: fill-first
  session-affinity: true
  session-affinity-ttl: 1h
remote-management:
  disable-control-panel: true
plugins:
  enabled: true
  dir: %q
  configs:
    codex-quota-spread:
      enabled: %t
      priority: 0
      providers: [codex]
      refresh_seconds: 1
      freshness_seconds: 3
      timeout_seconds: 2
      session_lease_seconds: 3600
      lease_weight: 1.0
      min_remaining_percent: 5.0
      refresh_workers: 4
`, port, authDir, proxy.URL, filepath.Join(root, "plugins"), enabled)
		configPath := filepath.Join(root, "config.yaml")
		mustWrite(t, configPath, []byte(config))
		logPath := filepath.Join(root, fmt.Sprintf("core-%t.log", enabled))
		logFile, err := os.Create(logPath)
		if err != nil {
			t.Fatal(err)
		}
		command := exec.Command(core, "-config", configPath, "-local-model")
		command.Dir = root
		command.Env = []string{
			"PATH=" + os.Getenv("PATH"),
			"HOME=" + root,
			"XDG_CONFIG_HOME=" + root,
			"SSL_CERT_FILE=" + certPath,
			"HTTP_PROXY=" + proxy.URL,
			"HTTPS_PROXY=" + proxy.URL,
			"ALL_PROXY=" + proxy.URL,
			"http_proxy=" + proxy.URL,
			"https_proxy=" + proxy.URL,
			"all_proxy=" + proxy.URL,
			"NO_PROXY=127.0.0.1,localhost",
			"no_proxy=127.0.0.1,localhost",
		}
		if runtime.GOOS == "darwin" {
			command.Env = append(command.Env, "GODEBUG=x509usefallbackroots=1")
		}
		command.Stdout = logFile
		command.Stderr = logFile
		if err := command.Start(); err != nil {
			t.Fatal(err)
		}
		stopped := make(chan error, 1)
		go func() { stopped <- command.Wait() }()
		var once sync.Once
		stop := func() {
			once.Do(func() {
				_ = command.Process.Signal(os.Interrupt)
				select {
				case <-stopped:
				case <-time.After(8 * time.Second):
					_ = command.Process.Kill()
					<-stopped
				}
				_ = logFile.Close()
			})
		}
		t.Cleanup(stop)

		base := fmt.Sprintf("http://127.0.0.1:%d", port)
		client := &http.Client{Timeout: time.Second}
		deadline := time.Now().Add(45 * time.Second)
		for time.Now().Before(deadline) {
			req, _ := http.NewRequest(http.MethodGet, base+"/v1/models", nil)
			req.Header.Set("Authorization", "Bearer test-key")
			response, err := client.Do(req)
			if err == nil {
				var catalog struct {
					Data []struct {
						ID string `json:"id"`
					} `json:"data"`
				}
				decodeErr := json.NewDecoder(response.Body).Decode(&catalog)
				_ = response.Body.Close()
				if response.StatusCode == http.StatusOK && decodeErr == nil {
					for _, model := range catalog.Data {
						if model.ID == testModel {
							return base, stop
						}
					}
				}
			}
			time.Sleep(100 * time.Millisecond)
		}
		stop()
		logs, _ := os.ReadFile(logPath)
		t.Fatalf("core did not start:\n%s", logs)
		return "", stop
	}

	callWith := func(base, promptCacheKey, headerSessionID string) string {
		for len(selected) > 0 {
			<-selected
		}
		payload := map[string]any{
			"model":  testModel,
			"input":  "test",
			"stream": false,
		}
		if promptCacheKey != "" {
			payload["prompt_cache_key"] = promptCacheKey
		}
		encoded, _ := json.Marshal(payload)
		req, _ := http.NewRequest(http.MethodPost, base+"/v1/responses", bytes.NewReader(encoded))
		req.Header.Set("Authorization", "Bearer test-key")
		req.Header.Set("Content-Type", "application/json")
		if headerSessionID != "" {
			req.Header.Set("Session-Id", headerSessionID)
		}
		response, err := (&http.Client{Timeout: 5 * time.Second}).Do(req)
		if err != nil {
			t.Fatal(err)
		}
		body, _ := io.ReadAll(response.Body)
		_ = response.Body.Close()
		if response.StatusCode != http.StatusOK {
			logs, _ := os.ReadFile(filepath.Join(root, "core-true.log"))
			t.Fatalf("request status %d: %s\n%s", response.StatusCode, body, logs)
		}
		select {
		case id := <-selected:
			return id
		case <-time.After(time.Second):
			t.Fatal("no real upstream request")
			return ""
		}
	}

	snapshotQuotaCalls := func() map[string]int {
		mu.Lock()
		defer mu.Unlock()
		out := make(map[string]int, len(quotaCalls))
		for k, v := range quotaCalls {
			out[k] = v
		}
		return out
	}

	waitAllRefreshed := func(base string, baseline map[string]int, pingCacheKey string) {
		t.Helper()
		deadline := time.Now().Add(10 * time.Second)
		for time.Now().Before(deadline) {
			_ = callWith(base, pingCacheKey, "")
			cur := snapshotQuotaCalls()
			if cur["a"] > baseline["a"] && cur["b"] > baseline["b"] && cur["c"] > baseline["c"] {
				// Allow background worker goroutines to finish writing into plugin cache.
				time.Sleep(150 * time.Millisecond)
				return
			}
			time.Sleep(250 * time.Millisecond)
		}
		logs, _ := os.ReadFile(filepath.Join(root, "core-true.log"))
		t.Fatalf("quota refresh did not complete for all 3 accounts (baseline=%v current=%v)\n%s", baseline, snapshotQuotaCalls(), logs)
	}

	base, stop := start(true)

	// 1. Cold start: initial stateless request delegates while background workers warm a, b, c in parallel.
	waitAllRefreshed(base, map[string]int{}, "")
	t.Logf("cold warmup completed; quota calls=%v", snapshotQuotaCalls())

	// 2. Session 1 (via prompt_cache_key) picks Account A (95% > 85% > 40%).
	if got := callWith(base, "sess-1", ""); got != "a" {
		t.Fatalf("session 1 turn 1 selected %s, want a (95%% remaining)", got)
	}
	t.Log("session 1 turn 1 picked account a (highest remaining quota 95%)")

	// 3. Session 2 (via Session-Id header, started immediately while A is still 95%) spreads to Account B!
	//    A has 1 active lease -> score 95/2 = 47.5; B has 0 leases -> score 85; C has 0 leases -> score 40.
	if got := callWith(base, "", "sess-2"); got != "b" {
		t.Fatalf("session 2 turn 1 selected %s, want b (spread onto next highest quota)", got)
	}
	t.Log("session 2 turn 1 spread onto account b (85% vs a=95/2=47.5)")

	// 4. Shift quotas so C is highest (90%) while A drops to 50% and B drops to 55%.
	//    Refresh cache, then verify Session 1 stays pinned to A and Session 2 stays pinned to B!
	mu.Lock()
	usedPercent["a"] = 50 // 50% remaining
	usedPercent["b"] = 45 // 55% remaining
	usedPercent["c"] = 10 // 90% remaining
	mu.Unlock()
	time.Sleep(1100 * time.Millisecond)
	waitAllRefreshed(base, snapshotQuotaCalls(), "sess-1")

	for turn := 2; turn <= 4; turn++ {
		if got := callWith(base, "sess-1", ""); got != "a" {
			t.Fatalf("session 1 turn %d drifted to %s, want sticky a", turn, got)
		}
		if got := callWith(base, "", "sess-2"); got != "b" {
			t.Fatalf("session 2 turn %d drifted to %s, want sticky b", turn, got)
		}
	}
	t.Log("repeat turns for session 1 and session 2 remained pinned to a and b after quota shift")

	// 5. Session 3 (new session) picks Account C (90% remaining, 0 leases).
	if got := callWith(base, "sess-3", ""); got != "c" {
		t.Fatalf("session 3 turn 1 selected %s, want c (90%% remaining)", got)
	}
	t.Log("session 3 picked account c (90% remaining)")

	// 6. Mark Account C exhausted (used_percent=100) and give A=90%, B=60%.
	//    New Session 4 must skip exhausted C and select A (90/2=45 > 60/2=30).
	mu.Lock()
	usedPercent["a"] = 10  // 90% remaining (1 lease -> 45)
	usedPercent["b"] = 40  // 60% remaining (1 lease -> 30)
	usedPercent["c"] = 100 // 0% remaining (exhausted)
	mu.Unlock()
	time.Sleep(1100 * time.Millisecond)
	waitAllRefreshed(base, snapshotQuotaCalls(), "sess-1")

	if got := callWith(base, "sess-4", ""); got != "a" {
		t.Fatalf("session 4 with exhausted c selected %s, want a", got)
	}
	t.Log("session 4 skipped exhausted account c and picked a")

	// 7. Partial 503 failure on Account C while A=60% (2 leases -> 20) and B=95% (1 lease -> 47.5).
	//    New Session 5 must still route cleanly to healthy Account B without stalling or failing.
	mu.Lock()
	usedPercent["a"] = 40 // 60% remaining
	usedPercent["b"] = 5  // 95% remaining
	failQuota["c"] = true
	mu.Unlock()
	time.Sleep(1100 * time.Millisecond)
	waitAllRefreshed(base, snapshotQuotaCalls(), "sess-1")

	if got := callWith(base, "sess-5", ""); got != "b" {
		t.Fatalf("session 5 during partial 503 on c selected %s, want b", got)
	}
	t.Log("session 5 routed cleanly to healthy account b despite 503 quota failure on c")

	stop()

	beforeDisabled := snapshotQuotaCalls()
	if beforeDisabled["a"] == 0 || beforeDisabled["b"] == 0 || beforeDisabled["c"] == 0 {
		t.Fatalf("expected real host quota callbacks for all 3 accounts, got %v", beforeDisabled)
	}
	totalBeforeDisabled := beforeDisabled["a"] + beforeDisabled["b"] + beforeDisabled["c"]

	// 8. Disabling the plugin stops background quota calls and restores core fill-first routing.
	base, stop = start(false)
	defer stop()
	for i := 1; i <= 3; i++ {
		if got := callWith(base, fmt.Sprintf("disabled-sess-%d", i), ""); got != "a" {
			t.Fatalf("disabled plugin request %d selected %s, want core fill-first account a", i, got)
		}
	}
	t.Log("disabled plugin restored core fill-first routing on account a")
	stop()

	afterDisabled := snapshotQuotaCalls()
	totalAfterDisabled := afterDisabled["a"] + afterDisabled["b"] + afterDisabled["c"]
	if totalAfterDisabled != totalBeforeDisabled {
		t.Fatalf("disabled plugin queried quota: before=%d after=%d", totalBeforeDisabled, totalAfterDisabled)
	}
	t.Logf("verified real core ABI: quotaCalls=%v deniedExternalHosts=%v", afterDisabled, blocked)
}

func mustWrite(t *testing.T, path string, raw []byte) {
	t.Helper()
	if err := os.WriteFile(path, raw, 0600); err != nil {
		t.Fatal(err)
	}
}

func TestManifest(t *testing.T) {
	raw, err := os.ReadFile("../manifest.json")
	if err != nil {
		t.Fatal(err)
	}
	var manifest struct {
		ID          string   `json:"id"`
		CoreVersion string   `json:"core_version"`
		SDK         string   `json:"sdk_version"`
		Across      bool     `json:"scheduler_across_priorities"`
		Providers   []string `json:"providers"`
	}
	if json.Unmarshal(raw, &manifest) != nil ||
		manifest.ID != "codex-quota-spread" ||
		manifest.CoreVersion != "8.1.20" ||
		manifest.SDK != "v8.1.20" ||
		manifest.Across ||
		len(manifest.Providers) != 1 || manifest.Providers[0] != "codex" {
		t.Fatalf("invalid distribution manifest: %+v", manifest)
	}
}
