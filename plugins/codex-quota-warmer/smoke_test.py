#!/usr/bin/env python3
"""C ABI smoke test for the compiled codex-quota-warmer shared library."""
import ctypes
import json
import sys
from pathlib import Path


class Buffer(ctypes.Structure):
    _fields_ = [("ptr", ctypes.c_void_p), ("len", ctypes.c_size_t)]


HOST_CALL = ctypes.CFUNCTYPE(
    ctypes.c_int,
    ctypes.c_void_p,
    ctypes.c_char_p,
    ctypes.POINTER(ctypes.c_uint8),
    ctypes.c_size_t,
    ctypes.POINTER(Buffer),
)
HOST_FREE = ctypes.CFUNCTYPE(None, ctypes.c_void_p, ctypes.c_size_t)
PLUGIN_CALL = ctypes.CFUNCTYPE(
    ctypes.c_int,
    ctypes.c_char_p,
    ctypes.POINTER(ctypes.c_uint8),
    ctypes.c_size_t,
    ctypes.POINTER(Buffer),
)
PLUGIN_FREE = ctypes.CFUNCTYPE(None, ctypes.c_void_p, ctypes.c_size_t)
PLUGIN_SHUTDOWN = ctypes.CFUNCTYPE(None)


class HostAPI(ctypes.Structure):
    _fields_ = [
        ("abi_version", ctypes.c_uint32),
        ("host_ctx", ctypes.c_void_p),
        ("call", HOST_CALL),
        ("free_buffer", HOST_FREE),
    ]


class PluginAPI(ctypes.Structure):
    _fields_ = [
        ("abi_version", ctypes.c_uint32),
        ("call", PLUGIN_CALL),
        ("free_buffer", PLUGIN_FREE),
        ("shutdown", PLUGIN_SHUTDOWN),
    ]


def main() -> int:
    lib_path = Path(sys.argv[1]) if len(sys.argv) > 1 else Path("artifacts/darwin-arm64/codex-quota-warmer-v1.0.0.dylib")
    lib = ctypes.CDLL(str(lib_path.resolve()))
    lib.cliproxy_plugin_init.argtypes = [ctypes.POINTER(HostAPI), ctypes.POINTER(PluginAPI)]
    lib.cliproxy_plugin_init.restype = ctypes.c_int

    keepalive = []

    @HOST_CALL
    def on_host_call(_ctx, method_b, _data, _size, out_ptr):
        method = method_b.decode("utf-8")
        if method == "host.auth.list":
            payload = {"files": [{"id": "smoke-codex", "auth_index": "idx-1", "provider": "codex", "email": "smoke@example.com"}]}
        elif method == "host.auth.models":
            payload = {"credentials": [{"id": "smoke-codex", "provider": "codex", "models": ["gpt-5.1-codex-mini", "gpt-5.4"]}]}
        elif method == "host.auth.get":
            payload = {"auth_index": "idx-1", "json": {"access_token": "tok-smoke", "account_id": "acct-1"}}
        elif method == "host.http.operation_open":
            payload = {"operation_id": "op-smoke"}
        elif method == "host.http.do":
            body = json.dumps({
                "plan_type": "plus",
                "rate_limit": {
                    "allowed": True,
                    "primary_window": {"used_percent": 0, "limit_window_seconds": 18000, "reset_after_seconds": 18000},
                    "secondary_window": {"used_percent": 15, "limit_window_seconds": 604800, "reset_after_seconds": 400000},
                },
            }).encode("utf-8")
            import base64
            payload = {"StatusCode": 200, "Headers": {}, "Body": base64.b64encode(body).decode("ascii")}
        else:
            payload = {}

        encoded = json.dumps({"ok": True, "result": payload}).encode("utf-8")
        buf = ctypes.create_string_buffer(encoded, len(encoded))
        keepalive.append(buf)
        out_ptr.contents.ptr = ctypes.addressof(buf)
        out_ptr.contents.len = len(encoded)
        return 0

    @HOST_FREE
    def on_host_free(_ptr, _size):
        pass

    host = HostAPI(abi_version=1, host_ctx=None, call=on_host_call, free_buffer=on_host_free)
    plugin = PluginAPI()
    rc = lib.cliproxy_plugin_init(ctypes.byref(host), ctypes.byref(plugin))
    assert rc == 0, f"init failed: {rc}"
    assert plugin.abi_version == 1

    def call_plugin(method: str, body: dict) -> dict:
        raw = json.dumps(body).encode("utf-8")
        arr = (ctypes.c_uint8 * len(raw))(*raw)
        out = Buffer()
        code = plugin.call(method.encode("utf-8"), arr, len(raw), ctypes.byref(out))
        assert code == 0, f"{method} returned code {code}"
        assert out.ptr and out.len > 0
        try:
            data = ctypes.string_at(out.ptr, out.len)
        finally:
            plugin.free_buffer(out.ptr, out.len)
        env = json.loads(data.decode("utf-8"))
        assert env.get("ok") is True, f"{method} failed: {env}"
        return env.get("result")

    import base64

    # 1. plugin.register
    reg = call_plugin("plugin.register", {"config_yaml": base64.b64encode(b"enabled: true\n").decode("ascii"), "schema_version": 12})
    assert reg["metadata"]["Name"] == "Codex Quota Warmer", reg
    assert reg["metadata"]["Version"] == "1.0.0", reg
    assert reg["metadata"]["Author"], reg
    assert reg["metadata"]["GitHubRepository"], reg
    assert reg["capabilities"]["management_api"] is True, reg

    # 2. management.register
    mreg = call_plugin("management.register", {"ResourceBasePath": "/v0/resource/plugins/codex-quota-warmer", "BasePath": "/v0/management"})
    assert len(mreg["routes"]) == 5, mreg
    assert len(mreg["resources"]) == 2, mreg
    assert mreg["resources"][0]["Menu"] == "Codex Quota Warmer", mreg

    # 3. management.handle -> /ui
    ui = call_plugin("management.handle", {"Method": "GET", "Path": "/v0/resource/plugins/codex-quota-warmer/ui"})
    assert ui["StatusCode"] == 200, ui
    html = base64.b64decode(ui["Body"]).decode("utf-8")
    assert "Codex Quota Warmer" in html and "Boştakileri Isıt" in html

    # 4. management.handle -> /logo.svg
    logo = call_plugin("management.handle", {"Method": "GET", "Path": "/v0/resource/plugins/codex-quota-warmer/logo.svg"})
    assert logo["StatusCode"] == 200, logo
    assert "<svg" in base64.b64decode(logo["Body"]).decode("utf-8")

    # 5. management.handle -> /status
    status = call_plugin("management.handle", {"Method": "GET", "Path": "/v0/management/codex-quota-warmer/status"})
    assert status["StatusCode"] == 200, status
    status_json = json.loads(base64.b64decode(status["Body"]).decode("utf-8"))
    assert status_json["counts"]["total"] == 1, status_json
    assert status_json["counts"]["idle"] == 1, status_json
    assert status_json["accounts"][0]["email"] == "smoke@example.com", status_json
    assert status_json["default_auto_model"] == "gpt-5.1-codex-mini", status_json

    # 6. plugin.shutdown
    call_plugin("plugin.shutdown", {})
    plugin.shutdown()
    print("C ABI smoke test PASSED:", lib_path)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
