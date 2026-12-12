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
	failResponsesOnce := map[string]bool{}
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
			if used == 0 {
				// Realistic idle ChatGPT window: reset_at == floor(now), reset_after_seconds == 0.
				nowSec := time.Now().Unix()
				fmt.Fprintf(
					writer,
					`{"rate_limit":{"allowed":true,"limit_reached":false,"primary_window":{"limit_window_seconds":18000,"used_percent":0,"reset_at":%d,"reset_after_seconds":0},"secondary_window":{"limit_window_seconds":604800,"used_percent":0,"reset_at":%d,"reset_after_seconds":0}}}`,
					nowSec, nowSec,
				)
				return
			}
			fmt.Fprintf(
				writer,
				`{"rate_limit":{"allowed":%t,"limit_reached":%t,"primary_window":{"limit_window_seconds":18000,"used_percent":%d,"reset_at":%d},"secondary_window":{"limit_window_seconds":604800,"used_percent":%d,"reset_at":%d}}}`,
				allowed, reached, used, time.Now().Unix()+3600, used, time.Now().Unix()+86400,
			)
			return
		}
		if strings.HasSuffix(req.URL.Path, "/responses") {
			mu.Lock()
			transientFail := failResponsesOnce[id]
			if transientFail {
				delete(failResponsesOnce, id)
			}
			mu.Unlock()
			if transientFail {
				selected <- id + ":503"
				writer.Header().Set("Retry-After", "1")
				http.Error(writer, `{"error":{"message":"transient upstream failure"}}`, http.StatusServiceUnavailable)
				return
			}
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

	start := func(enabled, sessionAffinity bool, label string) (string, func()) {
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
  session-affinity: %t
  session-affinity-ttl: 1h
remote-management:
  disable-control-panel: true
plugins:
  enabled: true
  dir: %q
  configs:
    codex-quota-spread:
      store:
        source: local-test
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
`, port, authDir, proxy.URL, sessionAffinity, filepath.Join(root, "plugins"), enabled)
		configPath := filepath.Join(root, "config.yaml")
		mustWrite(t, configPath, []byte(config))
		logPath := filepath.Join(root, fmt.Sprintf("core-%s.log", label))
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
		t.Fatalf("core (%s) did not start:\n%s", label, logs)
		return "", stop
	}

	callRaw := func(base, input, promptCacheKey, headerSessionID string) (int, []string) {
		for len(selected) > 0 {
			<-selected
		}
		payload := map[string]any{
			"model":  testModel,
			"input":  input,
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
		_, _ = io.ReadAll(response.Body)
		_ = response.Body.Close()
		var events []string
		for len(selected) > 0 {
			events = append(events, <-selected)
		}
		return response.StatusCode, events
	}

	callWith := func(base, input, promptCacheKey, headerSessionID, logLabel string) string {
		status, events := callRaw(base, input, promptCacheKey, headerSessionID)
		if status != http.StatusOK {
			logs, _ := os.ReadFile(filepath.Join(root, fmt.Sprintf("core-%s.log", logLabel)))
			t.Fatalf("request status %d (events=%v)\n%s", status, events, logs)
		}
		if len(events) == 0 {
			t.Fatal("no real upstream request")
		}
		return events[len(events)-1]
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

	waitAllRefreshed := func(base string, baseline map[string]int, pingCacheKey, logLabel string) {
		t.Helper()
		// Trigger one request to enqueue background refreshes for all accounts, then
		// poll quotaCalls before retrying so cold-start warmup doesn't create extra bindings.
		_ = callWith(base, "warmup-ping", pingCacheKey, "", logLabel)
		deadline := time.Now().Add(10 * time.Second)
		lastPing := time.Now()
		for time.Now().Before(deadline) {
			cur := snapshotQuotaCalls()
			if cur["a"] > baseline["a"] && cur["b"] > baseline["b"] && cur["c"] > baseline["c"] {
				time.Sleep(150 * time.Millisecond)
				return
			}
			if time.Since(lastPing) > 1200*time.Millisecond {
				_ = callWith(base, "warmup-ping", pingCacheKey, "", logLabel)
				lastPing = time.Now()
			}
			time.Sleep(50 * time.Millisecond)
		}
		logs, _ := os.ReadFile(filepath.Join(root, fmt.Sprintf("core-%s.log", logLabel)))
		t.Fatalf("quota refresh did not complete for all 3 accounts (baseline=%v current=%v)\n%s", baseline, snapshotQuotaCalls(), logs)
	}

	// === Scenario A: Plugin enabled + routing.session-affinity: true ===
	base, stop := start(true, true, "affinity-on")

	// 1. Cold start: single probe triggers parallel warmup of a, b, c while delegating.
	waitAllRefreshed(base, map[string]int{}, "", "affinity-on")
	t.Logf("cold warmup completed; quota calls=%v", snapshotQuotaCalls())

	// 2. Session 1 (via prompt_cache_key) picks Account A (95% > 85% > 40%).
	if got := callWith(base, "hello s1", "sess-1", "", "affinity-on"); got != "a" {
		t.Fatalf("session 1 turn 1 selected %s, want a (95%% remaining)", got)
	}
	t.Log("session 1 turn 1 picked account a (highest remaining quota 95%)")

	// 3. Session 2 (via Session-Id header, immediately while A is still 95%) spreads to Account B!
	if got := callWith(base, "hello s2", "", "sess-2", "affinity-on"); got != "b" {
		t.Fatalf("session 2 turn 1 selected %s, want b (spread onto next highest quota)", got)
	}
	t.Log("session 2 turn 1 spread onto account b (85% vs a=95/2=47.5)")

	// 4. Derived-session request (no prompt_cache_key, no Session-Id header):
	//    Wait: shift C to 90% and A/B to 50%/55% so derived session picks C, then
	//    verify Session 1 (a), Session 2 (b), AND derived session (c) stay sticky across quota shifts!
	mu.Lock()
	usedPercent["a"] = 50 // 50% remaining
	usedPercent["b"] = 45 // 55% remaining
	usedPercent["c"] = 10 // 90% remaining
	mu.Unlock()
	time.Sleep(1100 * time.Millisecond)
	waitAllRefreshed(base, snapshotQuotaCalls(), "sess-1", "affinity-on")

	for turn := 2; turn <= 3; turn++ {
		if got := callWith(base, "turn s1", "sess-1", "", "affinity-on"); got != "a" {
			t.Fatalf("session 1 turn %d drifted to %s, want sticky a", turn, got)
		}
		if got := callWith(base, "turn s2", "", "sess-2", "affinity-on"); got != "b" {
			t.Fatalf("session 2 turn %d drifted to %s, want sticky b", turn, got)
		}
	}
	if got := callWith(base, "derived-root-conversation-xyz", "", "", "affinity-on"); got != "c" {
		t.Fatalf("derived session turn 1 selected %s, want c (90%% remaining)", got)
	}
	// Shift C down to 30% while A rises to 90%, verify derived session stays pinned to C!
	mu.Lock()
	usedPercent["a"] = 10 // 90% remaining
	usedPercent["b"] = 40 // 60% remaining
	usedPercent["c"] = 70 // 30% remaining
	mu.Unlock()
	time.Sleep(1100 * time.Millisecond)
	waitAllRefreshed(base, snapshotQuotaCalls(), "sess-1", "affinity-on")
	if got := callWith(base, "derived-root-conversation-xyz", "", "", "affinity-on"); got != "c" {
		t.Fatalf("derived session turn 2 drifted to %s, want sticky c", got)
	}
	t.Log("verified sticky affinity for prompt_cache_key (a), Session-Id (b), and derived_session_id (c)")

	// 5. Mark Account C exhausted (used_percent=100); new Session 4 must skip exhausted C and select A.
	mu.Lock()
	usedPercent["c"] = 100
	mu.Unlock()
	time.Sleep(1100 * time.Millisecond)
	waitAllRefreshed(base, snapshotQuotaCalls(), "sess-1", "affinity-on")

	if got := callWith(base, "hello s4", "sess-4", "", "affinity-on"); got != "a" {
		t.Fatalf("session 4 with exhausted c selected %s, want a", got)
	}
	t.Log("session 4 skipped exhausted account c and picked a")

	// 6. Partial 503 quota failure on C while A=60% (2 leases -> 20) and B=95% (1 lease -> 47.5).
	mu.Lock()
	usedPercent["a"] = 40
	usedPercent["b"] = 5
	failQuota["c"] = true
	mu.Unlock()
	time.Sleep(1100 * time.Millisecond)
	waitAllRefreshed(base, snapshotQuotaCalls(), "sess-1", "affinity-on")

	if got := callWith(base, "hello s5", "sess-5", "", "affinity-on"); got != "b" {
		t.Fatalf("session 5 during partial 503 on c selected %s, want b", got)
	}
	t.Log("session 5 routed cleanly to healthy account b despite 503 quota failure on c")

	// 7. Transient 503 + Retry-After: 1 recovery on Account B (puts B into Status="error", Unavailable=true).
	//    After cooldown elapses and B reports realistic idle 0%-used window (reset_at==floor(now), reset_after_seconds==0),
	//    verify B is STILL refreshed and re-selected instead of permanently starved!
	mu.Lock()
	failQuota["c"] = false
	failResponsesOnce["b"] = true
	mu.Unlock()
	status, events := callRaw(base, "trigger transient 503 on b", "", "sess-2")
	t.Logf("transient 503 trigger on b: status=%d events=%v", status, events)

	mu.Lock()
	usedPercent["a"] = 60 // 40% remaining (2 leases -> 13.3)
	usedPercent["b"] = 0  // 100% idle remaining (realistic reset_at=now, reset_after_seconds=0)
	usedPercent["c"] = 60 // 40% remaining (1 lease -> 20)
	mu.Unlock()
	time.Sleep(1600 * time.Millisecond)
	waitAllRefreshed(base, snapshotQuotaCalls(), "sess-1", "affinity-on")

	if got := callWith(base, "post-recovery pick", "sess-recovered", "", "affinity-on"); got != "b" {
		t.Fatalf("recovered account b (Status=error / idle 0%% used) was starved; got %s want b", got)
	}
	t.Log("recovered error-status account b with idle 0%-used window was refreshed and selected")

	stop()

	// === Scenario B: Plugin enabled + routing.session-affinity: false ===
	// Same Session-Id header must spread via anonymous leases instead of pinning to a single account.
	mu.Lock()
	usedPercent["a"] = 5  // 95%
	usedPercent["b"] = 10 // 90%
	usedPercent["c"] = 15 // 85%
	failQuota["c"] = false
	mu.Unlock()

	base, stop = start(true, false, "affinity-off")
	waitAllRefreshed(base, snapshotQuotaCalls(), "", "affinity-off")

	seenOff := map[string]bool{}
	for i := 0; i < 3; i++ {
		got := callWith(base, fmt.Sprintf("non-sticky-%d", i), "", "same-header-sess", "affinity-off")
		seenOff[got] = true
	}
	if !seenOff["a"] || !seenOff["b"] || !seenOff["c"] {
		t.Fatalf("with routing.session-affinity: false, repeated same Session-Id did not spread across a,b,c: %v", seenOff)
	}
	t.Logf("routing.session-affinity: false spread repeated same Session-Id across all accounts: %v", seenOff)
	stop()

	beforeDisabled := snapshotQuotaCalls()
	if beforeDisabled["a"] == 0 || beforeDisabled["b"] == 0 || beforeDisabled["c"] == 0 {
		t.Fatalf("expected real host quota callbacks for all 3 accounts, got %v", beforeDisabled)
	}
	totalBeforeDisabled := beforeDisabled["a"] + beforeDisabled["b"] + beforeDisabled["c"]

	// === Scenario C: Plugin disabled restores core fill-first & stops quota calls ===
	base, stop = start(false, true, "disabled")
	defer stop()
	for i := 1; i <= 3; i++ {
		if got := callWith(base, "disabled-check", fmt.Sprintf("disabled-sess-%d", i), "", "disabled"); got != "a" {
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
