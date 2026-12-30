"""MIT License — Standalone Xiaomi / Mijia Local miIO Sidecar Connector v1 (`127.0.0.1:18197`).

Wraps `python-miio` lazily out-of-process so clean-room CatHub images contain zero
third-party vendor protocol libraries while supporting local LAN meal/weight events & feeding.
"""

from __future__ import annotations

import argparse
import hashlib
import ipaddress
import json
import logging
import os
import re
import signal
import socket
import struct
import threading
import time
import urllib.parse
from dataclasses import dataclass
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, Callable

LOGGER = logging.getLogger("sidecar_xiaomi")

_MIIO_TOKEN_RE = re.compile(r"^[0-9a-fA-F]{32}$")

XIAOMI_CAPABILITIES: dict[str, Any] = {
    "external_meal_weight_events": True,
    "supports_remote_feed": True,
}

XIAOMI_CONFIG_FORM_SCHEMA: list[dict[str, Any]] = [
    {"key": "name", "label": "设备名称", "type": "text", "required": False, "placeholder": "餐厅智能喂食器"},
    {"key": "room", "label": "所在房间", "type": "text", "required": False, "placeholder": "餐厅"},
    {"key": "ip", "label": "局域网 IP", "type": "text", "required": True, "placeholder": "192.168.1.88"},
    {
        "key": "token",
        "label": "本地 miIO Token (32位十六进制)",
        "type": "password",
        "required": True,
        "secret": True,
        "placeholder": "32 位局域网通信令牌",
    },
    {
        "key": "model",
        "label": "设备型号标识",
        "type": "text",
        "required": True,
        "default": "mmgg.feeder.petfeeder",
        "placeholder": "mmgg.feeder.petfeeder",
    },
]

XIAOMI_SIDECAR_MANIFEST: dict[str, Any] = {
    "ok": True,
    "schema_version": 1,
    "connector_id": "xiaomi",
    "provider": "xiaomi",
    "name": "Xiaomi Local LAN Pet Sidecar",
    "version": "1.0",
    "capabilities": dict(XIAOMI_CAPABILITIES),
    "config_form_schema": list(XIAOMI_CONFIG_FORM_SCHEMA),
    "device_plugins": [
        {
            "plugin_id": "xiaomi_pet_feeder",
            "domain": "device",
            "name": "米家局域网宠物设备连接器",
            "summary": "局域网 miIO 本地定量出粮、余粮与进食称重事件接入",
            "tier": "community_connector",
            "layer": "native",
            "default_enabled": True,
            "toggleable": True,
            "commercial_clean_safe": False,
            "capabilities": ["miio_lan", "external_meal_weight_events", "remote_feed"],
            "capability_traits": dict(XIAOMI_CAPABILITIES),
            "config_form_schema": list(XIAOMI_CONFIG_FORM_SCHEMA),
            "provider": "xiaomi",
            "device_kinds": ["feeder", "litter"],
        }
    ],
}


def validate_miio_lan_target(ip_raw: str, token_raw: str) -> tuple[str, str]:
    ip_str = str(ip_raw or "").strip()
    tok_str = str(token_raw or "").strip()
    if not ip_str:
        raise ValueError("LAN IP is required")
    ip_obj = ipaddress.ip_address(ip_str)
    if not (ip_obj.is_private or ip_obj.is_loopback):
        raise ValueError(f"miIO IP must be a private LAN or loopback address, got {ip_str}")
    if not _MIIO_TOKEN_RE.fullmatch(tok_str):
        raise ValueError("miIO token must be a 32-character hexadecimal string")
    return ip_str, tok_str.lower()


@dataclass
class _MiioInfoResult:
    raw: dict[str, Any]


def _pkcs7_pad_16(data: bytes) -> bytes:
    pad_len = 16 - (len(data) % 16)
    return data + bytes([pad_len]) * pad_len


def _pkcs7_unpad_16(data: bytes) -> bytes:
    if not data or (len(data) % 16) != 0:
        raise ValueError("Invalid AES-128-CBC block length in miIO response")
    pad_len = data[-1]
    if pad_len < 1 or pad_len > 16 or data[-pad_len:] != bytes([pad_len]) * pad_len:
        raise ValueError("Invalid PKCS#7 padding in miIO response")
    return data[:-pad_len]


class NativeMiioUdpDevice:
    """Zero-C-compiler local LAN miIO v2 UDP client (`port 54321`, `AES-128-CBC` via `pycryptodome`)."""

    MIIO_PORT = 54321
    MIIO_MAGIC = 0x2131
    HELLO_PACKET = b"\x21\x31\x00\x20" + (b"\xff" * 28)

    def __init__(
        self,
        ip: str,
        token: str,
        model: str | None = None,
        *,
        port: int = MIIO_PORT,
        timeout: float = 3.0,
    ) -> None:
        clean_ip, clean_tok = validate_miio_lan_target(ip, token)
        self.ip = clean_ip
        self.port = int(port)
        self.model = str(model or "").strip()
        self.timeout = float(timeout)
        self._token_bytes = bytes.fromhex(clean_tok)
        self._key = hashlib.md5(self._token_bytes).digest()
        self._iv = hashlib.md5(self._key + self._token_bytes).digest()
        self._device_id: int | None = None
        self._base_stamp: int = 0
        self._stamp_mono: float = 0.0
        self._msg_id: int = int(time.time()) % 10_000 + 1
        self._io_lock = threading.Lock()

    def _aes_encrypt(self, plaintext: bytes) -> bytes:
        from Crypto.Cipher import AES

        return AES.new(self._key, AES.MODE_CBC, self._iv).encrypt(_pkcs7_pad_16(plaintext))

    def _aes_decrypt(self, ciphertext: bytes) -> bytes:
        from Crypto.Cipher import AES

        return _pkcs7_unpad_16(AES.new(self._key, AES.MODE_CBC, self._iv).decrypt(ciphertext))

    def handshake(self, sock: socket.socket | None = None) -> tuple[int, int]:
        own_sock = sock is None
        udp = sock or socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        try:
            udp.settimeout(self.timeout)
            udp.sendto(self.HELLO_PACKET, (self.ip, self.port))
            resp, _ = udp.recvfrom(4096)
            if len(resp) < 32:
                raise RuntimeError(f"Short miIO hello response ({len(resp)} bytes)")
            magic, length, _unk, dev_id, stamp = struct.unpack(">HHIII", resp[:16])
            if magic != self.MIIO_MAGIC or length < 32:
                raise RuntimeError(f"Invalid miIO hello header magic=0x{magic:04x} len={length}")
            self._device_id = dev_id
            self._base_stamp = stamp
            self._stamp_mono = time.monotonic()
            return dev_id, stamp
        finally:
            if own_sock:
                udp.close()

    def send(self, method: str, params: Any = None) -> Any:
        with self._io_lock:
            last_exc: Exception | None = None
            for attempt in range(2):
                with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as udp:
                    udp.settimeout(self.timeout)
                    try:
                        if (
                            attempt > 0
                            or self._device_id is None
                            or (time.monotonic() - self._stamp_mono) > 60.0
                        ):
                            self.handshake(udp)
                        assert self._device_id is not None
                        self._msg_id = (self._msg_id % 999_999) + 1
                        rpc_doc: dict[str, Any] = {
                            "id": self._msg_id,
                            "method": str(method),
                            "params": [] if params is None else params,
                        }
                        raw_json = json.dumps(rpc_doc, separators=(",", ":"), ensure_ascii=False).encode("utf-8") + b"\x00"
                        cipher = self._aes_encrypt(raw_json)
                        elapsed = max(0, int(time.monotonic() - self._stamp_mono)) + 1
                        cur_stamp = (self._base_stamp + elapsed) & 0xFFFFFFFF
                        pkt_len = 32 + len(cipher)
                        hdr_prefix = struct.pack(">HHIII", self.MIIO_MAGIC, pkt_len, 0, self._device_id, cur_stamp)
                        checksum = hashlib.md5(hdr_prefix + self._token_bytes + cipher).digest()
                        udp.sendto(hdr_prefix + checksum + cipher, (self.ip, self.port))
                        resp, _ = udp.recvfrom(65535)
                        if len(resp) < 32:
                            raise RuntimeError(f"Short miIO RPC response ({len(resp)} bytes)")
                        magic, resp_len = struct.unpack(">HH", resp[:4])
                        if magic != self.MIIO_MAGIC or resp_len < 32 or resp_len > len(resp):
                            raise RuntimeError(f"Malformed miIO packet header magic=0x{magic:04x} len={resp_len}")
                        resp_cipher = resp[32:resp_len]
                        expected_md5 = hashlib.md5(resp[:16] + self._token_bytes + resp_cipher).digest()
                        if resp[16:32] != expected_md5:
                            raise RuntimeError("miIO response MD5 checksum mismatch (check 32-hex device token)")
                        if not resp_cipher:
                            return {}
                        plain = self._aes_decrypt(resp_cipher).rstrip(b"\x00").strip()
                        decoded = json.loads(plain.decode("utf-8"))
                        if isinstance(decoded, dict) and decoded.get("error"):
                            raise RuntimeError(f"miIO device returned error: {decoded['error']}")
                        if isinstance(decoded, dict) and "result" in decoded:
                            return decoded["result"]
                        return decoded
                    except Exception as exc:
                        last_exc = exc
                        self._device_id = None
            assert last_exc is not None
            raise last_exc

    def info(self) -> _MiioInfoResult:
        res = self.send("miIO.info", [])
        return _MiioInfoResult(raw=res if isinstance(res, dict) else {})


def _lazy_miio_device_factory(ip: str, token: str, model: str) -> Any:
    return NativeMiioUdpDevice(ip=ip, token=token, model=model or None)


class XiaomiMiioBridge:
    """Thin lazy wrapper around `python-miio` local UDP protocol."""

    def __init__(self, device_factory: Callable[[str, str, str], Any] | None = None) -> None:
        self._device_factory = device_factory or _lazy_miio_device_factory
        self._lock = threading.Lock()
        self._devices: dict[str, dict[str, Any]] = {}
        self._events: list[dict[str, Any]] = []

    def configure_device(
        self,
        device_id: str,
        *,
        ip: str,
        token: str,
        model: str = "mmgg.feeder.petfeeder",
        name: str = "",
    ) -> dict[str, Any]:
        clean_ip, clean_tok = validate_miio_lan_target(ip, token)
        clean_model = str(model or "mmgg.feeder.petfeeder").strip() or "mmgg.feeder.petfeeder"
        did = str(device_id or f"xiaomi_{clean_ip.replace('.', '_')}").strip()
        kind = "litter" if "litter" in clean_model.lower() else "feeder"
        entry = {
            "device_id": did,
            "ip": clean_ip,
            "token": clean_tok,
            "model": clean_model,
            "kind": kind,
            "name": str(name or f"Xiaomi {clean_model}").strip(),
        }
        with self._lock:
            self._devices[did] = entry
        return entry

    def probe_info(self, ip: str, token: str, model: str = "mmgg.feeder.petfeeder") -> dict[str, Any]:
        clean_ip, clean_tok = validate_miio_lan_target(ip, token)
        dev = self._device_factory(clean_ip, clean_tok, model)
        info = dev.info()
        raw = getattr(info, "raw", None)
        if isinstance(raw, dict):
            resolved_model = str(raw.get("model") or model)
            mac = str(raw.get("mac") or "")
            fw = str(raw.get("fw_ver") or "")
        else:
            resolved_model = str(getattr(info, "model", None) or model)
            mac = str(getattr(info, "mac_address", None) or "")
            fw = str(getattr(info, "firmware_version", None) or "")
        return {"ip": clean_ip, "model": resolved_model, "mac": mac, "fw_ver": fw}

    def fetch_snapshot(self) -> dict[str, dict[str, Any]]:
        with self._lock:
            items = list(self._devices.items())
        snap: dict[str, dict[str, Any]] = {}
        for did, meta in items:
            try:
                dev = self._device_factory(meta["ip"], meta["token"], meta["model"])
                res = dev.send("get_properties", [{"did": did, "siid": 2, "piid": 1}])
                snap[did] = {"online": True, "model": meta["model"], "properties": res}
            except Exception as exc:
                snap[did] = {"online": False, "model": meta["model"], "error": type(exc).__name__}
        return snap

    def execute_action(self, device_id: str, action: str, params: dict[str, Any], *, meta: dict[str, Any] | None = None) -> dict[str, Any]:
        with self._lock:
            entry = dict(self._devices.get(device_id) or {})
        if meta:
            if meta.get("ip") and meta.get("token"):
                clean_ip, clean_tok = validate_miio_lan_target(str(meta["ip"]), str(meta["token"]))
                entry["ip"] = clean_ip
                entry["token"] = clean_tok
                entry.setdefault("model", str(meta.get("model") or "mmgg.feeder.petfeeder"))
        if not entry.get("ip") or not entry.get("token"):
            raise RuntimeError(f"Xiaomi device '{device_id}' is not configured")
        dev = self._device_factory(entry["ip"], entry["token"], entry.get("model", "mmgg.feeder.petfeeder"))
        if action == "feeder_feed":
            grams = max(5, min(100, int(params.get("grams", 10))))
            portions = max(1, round(grams / 5))
            res = dev.send("action", {"did": device_id, "siid": 2, "aiid": 1, "in": [portions]})
            ev = {"ts": time.time(), "device_id": device_id, "type": "dispense", "grams": grams, "portions": portions}
            with self._lock:
                self._events = (self._events + [ev])[-100:]
            return {"ok": True, "action": action, "grams": grams, "portions": portions, "miio_result": res}
        if action == "status":
            return {"ok": True, "snapshot": self.fetch_snapshot().get(device_id, {})}
        raise ValueError(f"Unsupported Xiaomi sidecar action: {action}")

    def recent_events(self) -> list[dict[str, Any]]:
        with self._lock:
            return list(self._events)


class XiaomiSidecarServer(ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True


def make_xiaomi_sidecar_handler(bridge: XiaomiMiioBridge) -> type[BaseHTTPRequestHandler]:
    class _Handler(BaseHTTPRequestHandler):
        def log_message(self, fmt: str, *args: Any) -> None:  # pragma: no cover
            LOGGER.debug("Xiaomi Sidecar HTTP: " + fmt, *args)

        def _check_loopback(self) -> bool:
            if getattr(self.server, "_allow_non_loopback", False):
                return True
            cip = self.client_address[0] if self.client_address else ""
            if cip in ("127.0.0.1", "::1", "::ffff:127.0.0.1"):
                return True
            self._send_json(HTTPStatus.FORBIDDEN, {"ok": False, "error": "loopback only"})
            return False

        def _read_json(self) -> dict[str, Any]:
            n = int(self.headers.get("Content-Length") or 0)
            if n <= 0:
                return {}
            if n > 2 * 1024 * 1024:
                raise ValueError("Payload exceeds 2MB limit")
            data = json.loads(self.rfile.read(n).decode("utf-8"))
            return data if isinstance(data, dict) else {}

        def _send_json(self, status: int, obj: dict[str, Any]) -> None:
            raw = json.dumps(obj, ensure_ascii=False).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

        def do_GET(self) -> None:
            if not self._check_loopback():
                return
            path = urllib.parse.urlparse(self.path).path
            if path == "/health":
                self._send_json(
                    HTTPStatus.OK,
                    {
                        "ok": True,
                        "service": "cathub-sidecar-xiaomi",
                        "provider": "xiaomi",
                        "configured": bool(bridge._devices),
                        "active_sessions": [],
                    },
                )
                return
            if path in ("/v1/manifest", "/api/plugin/manifest"):
                self._send_json(HTTPStatus.OK, json.loads(json.dumps(XIAOMI_SIDECAR_MANIFEST, ensure_ascii=False)))
                return
            if path in ("/v1/snapshot", "/api/plugin/telemetry"):
                snap = bridge.fetch_snapshot()
                self._send_json(HTTPStatus.OK, {"ok": True, "configured": bool(bridge._devices), "snapshot": snap})
                return
            if path in ("/v1/events", "/api/plugin/events"):
                self._send_json(HTTPStatus.OK, {"ok": True, "events": bridge.recent_events()})
                return
            self._send_json(HTTPStatus.NOT_FOUND, {"ok": False, "error": f"unknown route: {path}"})

        def do_POST(self) -> None:
            if not self._check_loopback():
                return
            path = urllib.parse.urlparse(self.path).path
            try:
                body = self._read_json()
                sec = body.get("secrets") if isinstance(body.get("secrets"), dict) else body
                cfg = body.get("config") if isinstance(body.get("config"), dict) else body
                if path in ("/v1/credentials", "/api/plugin/credentials"):
                    ip = str(cfg.get("ip") or cfg.get("lan_ip") or body.get("ip") or body.get("lan_ip") or "").strip()
                    tok = str(sec.get("token") or sec.get("miio_token") or body.get("token") or body.get("miio_token") or "").strip()
                    model = str(cfg.get("model") or body.get("model") or "mmgg.feeder.petfeeder").strip()
                    if ip and tok:
                        bridge.configure_device(
                            str(body.get("device_id") or f"xiaomi_{ip.replace('.', '_')}"),
                            ip=ip,
                            token=tok,
                            model=model,
                        )
                    self._send_json(HTTPStatus.OK, {"ok": True})
                    return
                if path in ("/v1/bindings", "/api/plugin/bindings"):
                    devs = body.get("devices") if isinstance(body.get("devices"), list) else []
                    self._send_json(HTTPStatus.OK, {"ok": True, "bound": len(devs)})
                    return
                if path in ("/v1/discover", "/api/plugin/discover"):
                    ip = str(cfg.get("ip") or cfg.get("lan_ip") or body.get("ip") or body.get("lan_ip") or "").strip()
                    tok = str(sec.get("token") or sec.get("miio_token") or body.get("token") or body.get("miio_token") or "").strip()
                    model = str(cfg.get("model") or body.get("model") or "mmgg.feeder.petfeeder").strip()
                    name = str(body.get("name") or "").strip()
                    entry = bridge.configure_device("", ip=ip, token=tok, model=model, name=name)
                    probe: dict[str, Any] = {}
                    if bool(body.get("probe", False)):
                        probe = bridge.probe_info(ip, tok, model)
                    self._send_json(
                        HTTPStatus.OK,
                        {
                            "ok": True,
                            "devices": [
                                {
                                    "provider_device_id": entry["device_id"],
                                    "kind": entry["kind"],
                                    "name": entry["name"],
                                    "has_camera": False,
                                    "has_ptz": False,
                                    "config": {
                                        "ip": entry["ip"],
                                        "model": probe.get("model") or entry["model"],
                                        "external_meal_weight_events": True,
                                    },
                                }
                            ],
                        },
                    )
                    return
                if path in ("/v1/stream/acquire", "/v1/stream/release"):
                    self._send_json(HTTPStatus.OK, {"ok": True, "has_camera": False})
                    return
                if path in ("/v1/action", "/api/plugin/action"):
                    did = str(body.get("device_id") or "").strip()
                    if not did:
                        self._send_json(HTTPStatus.BAD_REQUEST, {"ok": False, "error": "missing device_id"})
                        return
                    action = str(body.get("action") or "").strip()
                    params = body.get("params") if isinstance(body.get("params"), dict) else {}
                    meta = {
                        "ip": cfg.get("ip") or cfg.get("lan_ip") or body.get("ip") or body.get("lan_ip"),
                        "token": sec.get("token") or sec.get("miio_token") or body.get("token") or body.get("miio_token"),
                        "model": cfg.get("model") or body.get("model"),
                    }
                    res = bridge.execute_action(did, action, params, meta=meta)
                    self._send_json(HTTPStatus.OK, {"ok": True, "result": res})
                    return
                self._send_json(HTTPStatus.NOT_FOUND, {"ok": False, "error": f"unknown route: {path}"})
            except ValueError as exc:
                self._send_json(HTTPStatus.BAD_REQUEST, {"ok": False, "error": str(exc)})
            except Exception as exc:
                safe_err = str(exc)
                tok_cand = str((body.get("secrets") or {}).get("token") or body.get("token") or "").strip() if "body" in locals() else ""
                if tok_cand and len(tok_cand) >= 8:
                    safe_err = safe_err.replace(tok_cand, "***")
                self._send_json(HTTPStatus.BAD_GATEWAY, {"ok": False, "error": safe_err})

        def do_DELETE(self) -> None:
            if not self._check_loopback():
                return
            path = urllib.parse.urlparse(self.path).path
            if path == "/v1/stream/release":
                self._send_json(HTTPStatus.OK, {"ok": True})
                return
            self._send_json(HTTPStatus.NOT_FOUND, {"ok": False, "error": f"unknown route: {path}"})

    return _Handler


def create_xiaomi_sidecar_http_server(
    host: str = "127.0.0.1",
    port: int = 18197,
    *,
    bridge: XiaomiMiioBridge | None = None,
) -> ThreadingHTTPServer:
    eff_bridge = bridge or XiaomiMiioBridge()
    srv = XiaomiSidecarServer((host, port), make_xiaomi_sidecar_handler(eff_bridge))
    srv._bridge = eff_bridge  # type: ignore[attr-defined]
    return srv


def main() -> None:  # pragma: no cover
    parser = argparse.ArgumentParser(description="Standalone Xiaomi Local LAN Sidecar Connector v1 for CatHub")
    parser.add_argument("--host", default=os.environ.get("XIAOMI_SIDECAR_HOST", "127.0.0.1"))
    parser.add_argument("--port", type=int, default=int(os.environ.get("XIAOMI_SIDECAR_PORT", "18197")))
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s [%(name)s] %(message)s")
    srv = create_xiaomi_sidecar_http_server(args.host, args.port)

    def _handle_sig(_signum: int, _frame: Any) -> None:
        threading.Thread(target=srv.shutdown, daemon=True).start()

    signal.signal(signal.SIGTERM, _handle_sig)
    signal.signal(signal.SIGINT, _handle_sig)
    LOGGER.info("cathub-sidecar-xiaomi listening on http://%s:%d", args.host, args.port)
    try:
        srv.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        srv.server_close()


if __name__ == "__main__":  # pragma: no cover
    main()
