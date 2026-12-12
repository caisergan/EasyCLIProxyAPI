package main

/*
#include <stdint.h>
#include <stdlib.h>

typedef struct { void* ptr; size_t len; } cqw_buffer;
typedef int (*cqw_host_call_fn)(void*, const char*, const uint8_t*, size_t, cqw_buffer*);
typedef void (*cqw_host_free_fn)(void*, size_t);
typedef struct {
	uint32_t abi_version;
	void* host_ctx;
	cqw_host_call_fn call;
	cqw_host_free_fn free_buffer;
} cqw_host_api;

typedef int (*cqw_plugin_call_fn)(char*, uint8_t*, size_t, cqw_buffer*);
typedef void (*cqw_plugin_free_fn)(void*, size_t);
typedef void (*cqw_plugin_shutdown_fn)(void);
typedef struct {
	uint32_t abi_version;
	cqw_plugin_call_fn call;
	cqw_plugin_free_fn free_buffer;
	cqw_plugin_shutdown_fn shutdown;
} cqw_plugin_api;

extern int codexWarmerCall(char*, uint8_t*, size_t, cqw_buffer*);
extern void codexWarmerFree(void*, size_t);
extern void codexWarmerShutdown(void);

static cqw_host_api cqw_host;
static void cqw_set_host(cqw_host_api* host) { cqw_host = *host; }
static int cqw_host_call(char* method, void* data, size_t len, cqw_buffer* out) {
	if (!cqw_host.call) return 1;
	return cqw_host.call(cqw_host.host_ctx, method, (const uint8_t*)data, len, out);
}
static void cqw_host_free(cqw_buffer out) {
	if (out.ptr && cqw_host.free_buffer) {
		cqw_host.free_buffer(out.ptr, out.len);
	}
}
*/
import "C"

import (
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"unsafe"

	"github.com/router-for-me/CLIProxyAPI/v8/sdk/pluginabi"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/pluginapi"
)

const maxRPCBuffer = 16 << 20

var pluginRuntime struct {
	sync.RWMutex
	engine *warmerEngine
}

func main() {}

//export cliproxy_plugin_init
func cliproxy_plugin_init(host *C.cqw_host_api, out *C.cqw_plugin_api) C.int {
	if host == nil || out == nil || uint32(host.abi_version) != pluginabi.ABIVersion || host.call == nil || host.free_buffer == nil {
		return 1
	}
	C.cqw_set_host(host)
	out.abi_version = C.uint32_t(pluginabi.ABIVersion)
	out.call = C.cqw_plugin_call_fn(C.codexWarmerCall)
	out.free_buffer = C.cqw_plugin_free_fn(C.codexWarmerFree)
	out.shutdown = C.cqw_plugin_shutdown_fn(C.codexWarmerShutdown)
	return 0
}

//export codexWarmerCall
func codexWarmerCall(method *C.char, data *C.uint8_t, size C.size_t, out *C.cqw_buffer) (code C.int) {
	if out == nil {
		return 1
	}
	out.ptr = nil
	out.len = 0
	defer func() {
		if r := recover(); r != nil {
			encoded, _ := pluginabi.NewErrorEnvelope("internal", fmt.Sprintf("plugin panic: %v", r))
			out.ptr = C.CBytes(encoded)
			out.len = C.size_t(len(encoded))
			code = 0
		}
	}()
	if method == nil || size > maxRPCBuffer || (size > 0 && data == nil) {
		return 1
	}

	raw := C.GoBytes(unsafe.Pointer(data), C.int(size))
	result, err := dispatchRPC(C.GoString(method), raw)
	var encoded []byte
	if err != nil {
		encoded, _ = pluginabi.NewErrorEnvelope("codex_quota_warmer", err.Error())
	} else {
		payload, marshalErr := json.Marshal(result)
		if marshalErr != nil {
			encoded, _ = pluginabi.NewErrorEnvelope("marshal_error", marshalErr.Error())
		} else {
			encoded, _ = json.Marshal(pluginabi.Envelope{OK: true, Result: payload})
		}
	}
	out.ptr = C.CBytes(encoded)
	out.len = C.size_t(len(encoded))
	return 0
}

//export codexWarmerFree
func codexWarmerFree(ptr unsafe.Pointer, size C.size_t) {
	C.free(ptr)
}

//export codexWarmerShutdown
func codexWarmerShutdown() {
	stopEngine()
}

func stopEngine() {
	pluginRuntime.Lock()
	eng := pluginRuntime.engine
	pluginRuntime.engine = nil
	pluginRuntime.Unlock()
	if eng != nil {
		eng.stop()
	}
}

func dispatchRPC(method string, raw []byte) (any, error) {
	switch method {
	case pluginabi.MethodPluginRegister, pluginabi.MethodPluginReconfigure:
		var req struct {
			ConfigYAML []byte `json:"config_yaml"`
		}
		if len(raw) > 0 {
			if err := json.Unmarshal(raw, &req); err != nil {
				return nil, fmt.Errorf("invalid lifecycle payload: %w", err)
			}
		}
		cfg, err := parseConfigYAML(req.ConfigYAML)
		if err != nil {
			return nil, err
		}
		pluginRuntime.Lock()
		if pluginRuntime.engine == nil {
			pluginRuntime.engine = newWarmerEngine(cfg, invokeHost, defaultStatePath())
		} else {
			pluginRuntime.engine.updateConfig(cfg)
		}
		logoPath := pluginRuntime.engine.getResourceBasePath() + resourceLogoPath
		pluginRuntime.Unlock()
		return buildRegistration(logoPath), nil

	case pluginabi.MethodPluginQuiesce, pluginabi.MethodPluginShutdown:
		stopEngine()
		return struct{}{}, nil

	case pluginabi.MethodManagementRegister:
		var req pluginapi.ManagementRegistrationRequest
		if len(raw) > 0 {
			_ = json.Unmarshal(raw, &req)
		}
		pluginRuntime.RLock()
		eng := pluginRuntime.engine
		pluginRuntime.RUnlock()
		if eng == nil {
			return nil, errors.New("plugin engine not initialized")
		}
		return eng.registerManagement(req), nil

	case pluginabi.MethodManagementHandle:
		var req struct {
			pluginapi.ManagementRequest
			HostCallbackID string `json:"host_callback_id"`
		}
		if err := json.Unmarshal(raw, &req); err != nil {
			return nil, fmt.Errorf("invalid management request: %w", err)
		}
		pluginRuntime.RLock()
		eng := pluginRuntime.engine
		pluginRuntime.RUnlock()
		if eng == nil {
			return nil, errors.New("plugin engine not initialized")
		}
		return eng.handleManagement(req.ManagementRequest, req.HostCallbackID), nil

	default:
		return nil, fmt.Errorf("unsupported plugin method %q", method)
	}
}

func buildRegistration(logoPath string) any {
	return struct {
		SchemaVersion uint32             `json:"schema_version"`
		Metadata      pluginapi.Metadata `json:"metadata"`
		Capabilities  map[string]bool    `json:"capabilities"`
	}{
		SchemaVersion: pluginabi.SchemaVersion,
		Metadata: pluginapi.Metadata{
			Name:             pluginName,
			Version:          pluginVersion,
			Author:           pluginAuthor,
			GitHubRepository: "https://github.com/router-for-me/EasyCLIProxyAPI",
			Logo:             logoPath,
			ConfigFields:     pluginConfigFields(),
		},
		Capabilities: map[string]bool{
			"management_api": true,
		},
	}
}

func invokeHost(method string, request any, result any) error {
	raw, err := json.Marshal(request)
	if err != nil {
		return err
	}
	cMethod := C.CString(method)
	defer C.free(unsafe.Pointer(cMethod))
	cData := C.CBytes(raw)
	defer C.free(cData)

	var out C.cqw_buffer
	code := C.cqw_host_call(cMethod, cData, C.size_t(len(raw)), &out)
	defer C.cqw_host_free(out)

	if code != 0 || out.ptr == nil || out.len > maxRPCBuffer {
		return fmt.Errorf("host callback %s failed (code=%d)", method, int(code))
	}
	var env pluginabi.Envelope
	if err := json.Unmarshal(C.GoBytes(out.ptr, C.int(out.len)), &env); err != nil {
		return fmt.Errorf("decode host response for %s: %w", method, err)
	}
	if !env.OK {
		if env.Error != nil && env.Error.Message != "" {
			return errors.New(env.Error.Message)
		}
		return fmt.Errorf("host callback %s returned error", method)
	}
	if result != nil && len(env.Result) > 0 {
		if err := json.Unmarshal(env.Result, result); err != nil {
			return fmt.Errorf("unmarshal host result for %s: %w", method, err)
		}
	}
	return nil
}
