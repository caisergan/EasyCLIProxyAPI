package main

/*
#include <stdint.h>
#include <stdlib.h>
typedef struct { void* ptr; size_t len; } cliproxy_buffer;
typedef int (*host_call_fn)(void*, const char*, const uint8_t*, size_t, cliproxy_buffer*);
typedef void (*host_free_fn)(void*, size_t);
typedef struct { uint32_t abi_version; void* host_ctx; host_call_fn call; host_free_fn free_buffer; } cliproxy_host_api;
typedef int (*plugin_call_fn)(char*, uint8_t*, size_t, cliproxy_buffer*);
typedef void (*plugin_free_fn)(void*, size_t);
typedef void (*plugin_shutdown_fn)(void);
typedef struct { uint32_t abi_version; plugin_call_fn call; plugin_free_fn free_buffer; plugin_shutdown_fn shutdown; } cliproxy_plugin_api;
extern int cliproxyPluginCall(char*, uint8_t*, size_t, cliproxy_buffer*);
extern void cliproxyPluginFree(void*, size_t);
extern void cliproxyPluginShutdown(void);
static cliproxy_host_api host_api;
static void set_host(cliproxy_host_api* host) { host_api = *host; }
static int host_call(char* method, void* data, size_t len, cliproxy_buffer* out) {
	if (!host_api.call) return 1;
	return host_api.call(host_api.host_ctx, method, data, len, out);
}
static void host_free(cliproxy_buffer out) {
	if (out.ptr && host_api.free_buffer) host_api.free_buffer(out.ptr, out.len);
}
*/
import "C"

import (
	"encoding/json"
	"errors"
	"sync"
	"unsafe"

	"github.com/router-for-me/CLIProxyAPI/v8/sdk/pluginabi"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/pluginapi"
)

const (
	pluginName    = "codex-quota-spread"
	pluginVersion = "0.1.0"
	maxRPCPayload = 16 << 20
)

var runtimeState struct {
	sync.RWMutex
	worker *engine
}

func main() {}

//export cliproxy_plugin_init
func cliproxy_plugin_init(host *C.cliproxy_host_api, out *C.cliproxy_plugin_api) C.int {
	if host == nil || out == nil || uint32(host.abi_version) != pluginabi.ABIVersion {
		return 1
	}
	C.set_host(host)
	out.abi_version = C.uint32_t(pluginabi.ABIVersion)
	out.call = C.plugin_call_fn(C.cliproxyPluginCall)
	out.free_buffer = C.plugin_free_fn(C.cliproxyPluginFree)
	out.shutdown = C.plugin_shutdown_fn(C.cliproxyPluginShutdown)
	return 0
}

//export cliproxyPluginCall
func cliproxyPluginCall(method *C.char, data *C.uint8_t, size C.size_t, out *C.cliproxy_buffer) C.int {
	if out == nil {
		return 1
	}
	out.ptr = nil
	out.len = 0
	if method == nil || size > maxRPCPayload || (data == nil && size > 0) {
		return 1
	}
	var raw []byte
	if size > 0 {
		raw = C.GoBytes(unsafe.Pointer(data), C.int(size))
	}
	result, err := dispatch(C.GoString(method), raw)
	envelope := pluginabi.Envelope{OK: err == nil}
	if err != nil {
		envelope.Error = &pluginabi.Error{Code: "codex_quota_spread_error", Message: err.Error()}
	} else {
		envelope.Result, _ = json.Marshal(result)
	}
	encoded, _ := json.Marshal(envelope)
	out.ptr = C.CBytes(encoded)
	out.len = C.size_t(len(encoded))
	return 0
}

//export cliproxyPluginFree
func cliproxyPluginFree(ptr unsafe.Pointer, size C.size_t) {
	C.free(ptr)
}

//export cliproxyPluginShutdown
func cliproxyPluginShutdown() {
	shutdown()
}

func shutdown() {
	runtimeState.Lock()
	old := runtimeState.worker
	runtimeState.worker = nil
	runtimeState.Unlock()
	if old != nil {
		old.stop()
	}
}

func dispatch(method string, raw []byte) (any, error) {
	switch method {
	case pluginabi.MethodPluginRegister, pluginabi.MethodPluginReconfigure:
		var request struct {
			ConfigYAML []byte `json:"config_yaml"`
		}
		if len(raw) > 0 {
			if err := json.Unmarshal(raw, &request); err != nil {
				return nil, errors.New("invalid lifecycle request")
			}
		}
		cfg, err := parseConfig(request.ConfigYAML)
		if err != nil {
			return nil, err
		}
		next := newEngine(cfg, callHost)
		runtimeState.Lock()
		old := runtimeState.worker
		runtimeState.worker = next
		runtimeState.Unlock()
		if old != nil {
			old.stop()
		}
		return registration(), nil
	case pluginabi.MethodPluginQuiesce, pluginabi.MethodPluginShutdown:
		shutdown()
		return struct{}{}, nil
	case pluginabi.MethodSchedulerPick:
		var request pluginapi.SchedulerPickRequest
		if err := json.Unmarshal(raw, &request); err != nil {
			return pluginapi.SchedulerPickResponse{}, nil
		}
		runtimeState.RLock()
		defer runtimeState.RUnlock()
		if runtimeState.worker == nil {
			return pluginapi.SchedulerPickResponse{}, nil
		}
		return runtimeState.worker.pick(request), nil
	default:
		return nil, errors.New("unsupported method")
	}
}

func callHost(method string, request any, result any) error {
	raw, err := json.Marshal(request)
	if err != nil {
		return err
	}
	name := C.CString(method)
	defer C.free(unsafe.Pointer(name))
	data := C.CBytes(raw)
	defer C.free(data)
	var out C.cliproxy_buffer
	code := C.host_call(name, data, C.size_t(len(raw)), &out)
	defer C.host_free(out)
	if code != 0 || out.ptr == nil || out.len > maxRPCPayload {
		return errors.New("host callback unavailable")
	}
	var envelope pluginabi.Envelope
	if json.Unmarshal(C.GoBytes(out.ptr, C.int(out.len)), &envelope) != nil || !envelope.OK {
		return errors.New("host callback failed")
	}
	if result != nil {
		return json.Unmarshal(envelope.Result, result)
	}
	return nil
}

func registration() any {
	return struct {
		Schema       uint32             `json:"schema_version"`
		Metadata     pluginapi.Metadata `json:"metadata"`
		Capabilities map[string]bool    `json:"capabilities"`
	}{
		Schema: pluginabi.SchemaVersion,
		Metadata: pluginapi.Metadata{
			Name:             pluginName,
			Version:          pluginVersion,
			Author:           "EasyCLIProxyAPI",
			GitHubRepository: "https://github.com/router-for-me/EasyCLIProxyAPI",
			ConfigFields: []pluginapi.ConfigField{
				{
					Name:        "providers",
					Type:        pluginapi.ConfigFieldTypeArray,
					Default:     []string{"codex"},
					Description: `Supported providers (only "codex" is allowed; an empty array pauses quota-spread scheduling while preserving manual account priorities).`,
				},
				{
					Name:        "refresh_seconds",
					Type:        pluginapi.ConfigFieldTypeInteger,
					Default:     60,
					Description: "Background Codex quota refresh interval in seconds (1-3600), triggered on incoming requests.",
				},
				{
					Name:        "freshness_seconds",
					Type:        pluginapi.ConfigFieldTypeInteger,
					Default:     180,
					Description: "Maximum quota snapshot age in seconds (refresh_seconds-7200) before a cached reading is considered stale.",
				},
				{
					Name:        "timeout_seconds",
					Type:        pluginapi.ConfigFieldTypeInteger,
					Default:     10,
					Description: "Per-request HTTP timeout in seconds (1-30) for background quota fetches via host HTTP callbacks.",
				},
				{
					Name:        "session_lease_seconds",
					Type:        pluginapi.ConfigFieldTypeInteger,
					Default:     3600,
					Description: "Active session binding and spread-lease duration in seconds (0-86400; 0 disables lease spreading and sticky tracking; set to match routing.session-affinity-ttl).",
				},
				{
					Name:        "lease_weight",
					Type:        pluginapi.ConfigFieldTypeNumber,
					Default:     1.0,
					Description: "Spreading penalty per active session lease in score = effective_remaining / (1 + lease_weight * active_leases) (0.0-10.0; 0 disables lease penalty).",
				},
				{
					Name:        "min_remaining_percent",
					Type:        pluginapi.ConfigFieldTypeNumber,
					Default:     5.0,
					Description: "Soft reserve floor in percent (0.0-99.0); accounts at or above this remaining quota are strongly preferred before falling back to lower positive accounts.",
				},
				{
					Name:        "refresh_workers",
					Type:        pluginapi.ConfigFieldTypeInteger,
					Default:     4,
					Description: "Bounded concurrent background refresh worker count (1-16) for warming Codex account quota in parallel.",
				},
			},
		},
		Capabilities: map[string]bool{
			"scheduler":                   true,
			"scheduler_across_priorities": false,
		},
	}
}
