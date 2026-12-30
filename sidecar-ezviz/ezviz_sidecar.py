"""MIT Open-Source Sidecar Connector v1 HTTP service for EZVIZ cameras (`127.0.0.1:18196`)."""

from __future__ import annotations

import argparse
import json
import logging
import os
import signal
import threading
import urllib.parse
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any

LOGGER = logging.getLogger("sidecar_ezviz")

EZVIZ_CAPABILITIES: dict[str, Any] = {
    "supports_ptz": True,
    "supports_sidecar_ptz": True,
    "supports_day_night": True,
    "supports_switches": True,
}

EZVIZ_CONFIG_FORM_SCHEMA: list[dict[str, Any]] = [
    {"key": "name", "label": "设备名称", "type": "text", "required": True, "placeholder": "客厅摄像机"},
    {"key": "room", "label": "所在房间", "type": "text", "required": True, "placeholder": "客厅"},
    {"key": "ip", "label": "局域网 IP", "type": "text", "required": True, "placeholder": "192.168.1.50"},
    {"key": "serial", "label": "设备序列号", "type": "text", "required": True, "placeholder": "机身底部 9 位序列号"},
    {
        "key": "verify_code",
        "label": "机身验证码",
        "type": "password",
        "required": True,
        "secret": True,
        "placeholder": "机身标签 6 位字母验证码",
    },
    {"key": "account", "label": "云台账号 (可选)", "type": "text", "required": False, "secret": True},
    {"key": "password", "label": "云台密码 (可选)", "type": "password", "required": False, "secret": True},
    {"key": "region_url", "label": "服务区域", "type": "text", "required": False, "default": "api.ys7.com"},
]

EZVIZ_SIDECAR_MANIFEST: dict[str, Any] = {
    "ok": True,
    "schema_version": 1,
    "connector_id": "ezviz",
    "provider": "ezviz",
    "name": "EZVIZ Camera Sidecar",
    "version": "1.0",
    "capabilities": dict(EZVIZ_CAPABILITIES),
    "config_form_schema": list(EZVIZ_CONFIG_FORM_SCHEMA),
    "device_plugins": [
        {
            "plugin_id": "ezviz_camera",
            "domain": "device",
            "name": "萤石云台摄像机连接器",
            "summary": "局域网 RTSP 双码流接入、云台转动、日夜切换与硬件开关控制",
            "tier": "community_connector",
            "layer": "native",
            "default_enabled": True,
            "toggleable": True,
            "commercial_clean_safe": False,
            "capabilities": ["rtsp_video", "sidecar_ptz", "day_night", "hardware_switches"],
            "capability_traits": dict(EZVIZ_CAPABILITIES),
            "config_form_schema": list(EZVIZ_CONFIG_FORM_SCHEMA),
            "provider": "ezviz",
            "device_kinds": ["camera"],
        }
    ],
}


class EzvizSidecarServer(ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True


def make_ezviz_sidecar_handler(bridge: Any) -> type[BaseHTTPRequestHandler]:
    state_lock = threading.Lock()
    cached_secrets: dict[str, Any] = {}
    cached_config: dict[str, Any] = {}
    bindings_by_id: dict[str, dict[str, Any]] = {}

    def _merge_device_context(device_id: str, body: dict[str, Any]) -> dict[str, Any]:
        with state_lock:
            bound = dict(bindings_by_id.get(device_id) or {})
            base_cfg = dict(cached_config)
            base_sec = dict(cached_secrets)
        dev_body = body.get("device") if isinstance(body.get("device"), dict) else {}
        cfg = {
            **base_cfg,
            **(bound.get("config") if isinstance(bound.get("config"), dict) else {}),
            **(dev_body.get("config") if isinstance(dev_body.get("config"), dict) else {}),
            **(body.get("config") if isinstance(body.get("config"), dict) else {}),
        }
        sec = {
            **base_sec,
            **(body.get("secrets") if isinstance(body.get("secrets"), dict) else {}),
        }
        return {
            **bound,
            **dev_body,
            "device_id": device_id,
            "provider": "ezviz",
            "config": cfg,
            "secrets": sec,
        }

    class _Handler(BaseHTTPRequestHandler):
        def log_message(self, fmt: str, *args: Any) -> None:  # pragma: no cover
            LOGGER.debug("EZVIZ Sidecar HTTP: " + fmt, *args)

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
                with state_lock:
                    configured = bool(cached_secrets.get("account") or bindings_by_id)
                self._send_json(
                    HTTPStatus.OK,
                    {
                        "ok": True,
                        "service": "cathub-sidecar-ezviz",
                        "provider": "ezviz",
                        "configured": configured,
                        "active_sessions": [],
                    },
                )
                return
            if path in ("/v1/manifest", "/api/plugin/manifest"):
                self._send_json(HTTPStatus.OK, json.loads(json.dumps(EZVIZ_SIDECAR_MANIFEST, ensure_ascii=False)))
                return
            if path in ("/v1/snapshot", "/api/plugin/telemetry"):
                with state_lock:
                    snap = {did: {"online": True} for did in bindings_by_id}
                    configured = bool(cached_secrets or bindings_by_id)
                self._send_json(HTTPStatus.OK, {"ok": True, "configured": configured, "snapshot": snap})
                return
            if path in ("/v1/events", "/api/plugin/events"):
                self._send_json(HTTPStatus.OK, {"ok": True, "events": [], "snapshot": {}})
                return
            self._send_json(HTTPStatus.NOT_FOUND, {"ok": False, "error": f"unknown route: {path}"})

        def do_POST(self) -> None:
            if not self._check_loopback():
                return
            path = urllib.parse.urlparse(self.path).path
            try:
                body = self._read_json()
                if path in ("/v1/credentials", "/api/plugin/credentials"):
                    sec = body.get("secrets") if isinstance(body.get("secrets"), dict) else body
                    cfg = body.get("config") if isinstance(body.get("config"), dict) else body
                    with state_lock:
                        for k in ("account", "password", "verify_code", "token"):
                            if sec.get(k) not in (None, ""):
                                cached_secrets[k] = sec[k]
                        for k in ("region_url", "serial", "ip"):
                            if cfg.get(k) not in (None, ""):
                                cached_config[k] = cfg[k]
                    self._send_json(HTTPStatus.OK, {"ok": True})
                    return
                if path in ("/v1/bindings", "/api/plugin/bindings"):
                    devs = body.get("devices") if isinstance(body.get("devices"), list) else []
                    with state_lock:
                        bindings_by_id.clear()
                        for d in devs:
                            if isinstance(d, dict) and d.get("device_id"):
                                bindings_by_id[str(d["device_id"])] = dict(d)
                    self._send_json(HTTPStatus.OK, {"ok": True, "bound": len(bindings_by_id)})
                    return
                if path in ("/v1/discover", "/api/plugin/discover"):
                    sec = body.get("secrets") if isinstance(body.get("secrets"), dict) else body
                    cfg = body.get("config") if isinstance(body.get("config"), dict) else body
                    account = str(sec.get("account") or body.get("account") or "").strip()
                    password = str(sec.get("password") or body.get("password") or "")
                    region_url = str(cfg.get("region_url") or body.get("region_url") or "api.ys7.com").strip()
                    sms_code = str(sec.get("sms_code") or body.get("sms_code") or "").strip()
                    if account and password:
                        res = bridge.discover_account_cameras(
                            account=account,
                            password=password,
                            region_url=region_url,
                            sms_code=sms_code,
                        )
                        cams = res.get("cameras") or []
                        devices = [
                            {
                                "provider_device_id": str(c.get("serial") or ""),
                                "kind": "camera",
                                "name": str(c.get("name") or c.get("serial") or "EZVIZ Camera"),
                                "has_camera": True,
                                "has_ptz": True,
                                "config": {
                                    "serial": str(c.get("serial") or ""),
                                    "ip": str(c.get("local_ip") or ""),
                                    "region_url": region_url,
                                },
                            }
                            for c in cams
                            if isinstance(c, dict)
                        ]
                        self._send_json(HTTPStatus.OK, {**res, "ok": True, "devices": devices})
                        return
                    ip = str(cfg.get("ip") or body.get("ip") or "").strip()
                    vcode = str(sec.get("verify_code") or body.get("verify_code") or "").strip()
                    serial = str(cfg.get("serial") or body.get("serial") or "").strip().upper()
                    name = str(body.get("name") or serial or "摄像机").strip()
                    main_u, sub_u = bridge.build_local_streams(ip, vcode)
                    self._send_json(
                        HTTPStatus.OK,
                        {
                            "ok": True,
                            "devices": [
                                {
                                    "provider_device_id": serial or ip,
                                    "kind": "camera",
                                    "name": name,
                                    "has_camera": True,
                                    "has_ptz": True,
                                    "main_rtsp": main_u,
                                    "sub_rtsp": sub_u,
                                    "config": {"ip": ip, "serial": serial, "region_url": region_url},
                                }
                            ],
                        },
                    )
                    return
                if path == "/v1/stream/acquire":
                    did = str(body.get("device_id") or "").strip() or "ezviz"
                    dev = _merge_device_context(did, body)
                    ip = str((dev.get("config") or {}).get("ip") or body.get("ip") or "").strip()
                    vcode = str((dev.get("secrets") or {}).get("verify_code") or body.get("verify_code") or "").strip()
                    main_u, sub_u = bridge.build_local_streams(ip, vcode)
                    self._send_json(HTTPStatus.OK, {"ok": True, "main_rtsp": main_u, "sub_rtsp": sub_u})
                    return
                if path == "/v1/stream/release":
                    self._send_json(HTTPStatus.OK, {"ok": True})
                    return
                if path in ("/v1/action", "/api/plugin/action"):
                    did = str(body.get("device_id") or "").strip()
                    if not did:
                        self._send_json(HTTPStatus.BAD_REQUEST, {"ok": False, "error": "missing device_id"})
                        return
                    action = str(body.get("action") or "").strip()
                    params = body.get("params") if isinstance(body.get("params"), dict) else {}
                    dev = _merge_device_context(did, body)
                    if action == "ptz":
                        kw: dict[str, Any] = {
                            "action": str(params.get("ptz_action") or "nudge"),
                            "direction": int(params.get("direction", 0)),
                            "speed": int(params.get("speed", 5)),
                        }
                        if params.get("duration_sec") is not None:
                            kw["duration_sec"] = params["duration_sec"]
                        if params.get("wait_stop"):
                            kw["wait_stop"] = bool(params["wait_stop"])
                        res = bridge.ptz_control(dev, **kw)
                    elif action == "switch":
                        res = bridge.set_switch(
                            dev,
                            switch_key=str(params.get("key") or ""),
                            enable=bool(params.get("enable", False)),
                        )
                    elif action == "day_night_mode":
                        res = bridge.set_day_night_mode(
                            dev,
                            mode=params.get("mode", "auto"),
                            sensitivity=int(params.get("sensitivity", 3)),
                        )
                    elif action == "warm_ptz":
                        bridge.warm_ptz_session(dev)
                        res = {"ok": True}
                    elif action == "authenticate":
                        sec = dev.get("secrets") or {}
                        cfg = dev.get("config") or {}
                        res = bridge.authenticate_account(
                            account=str(params.get("account") or sec.get("account") or ""),
                            password=str(params.get("password") or sec.get("password") or ""),
                            region_url=str(params.get("region_url") or cfg.get("region_url") or "api.ys7.com"),
                            sms_code=str(params.get("sms_code") or ""),
                            token_dict=sec.get("token") if isinstance(sec.get("token"), dict) else None,
                            allow_send_mfa=bool(params.get("allow_send_mfa", True)),
                        )
                    else:
                        raise ValueError(f"Unsupported EZVIZ sidecar action: {action}")
                    self._send_json(HTTPStatus.OK, {"ok": True, "result": res})
                    return
                self._send_json(HTTPStatus.NOT_FOUND, {"ok": False, "error": f"unknown route: {path}"})
            except ValueError as exc:
                self._send_json(HTTPStatus.BAD_REQUEST, {"ok": False, "error": str(exc)})
            except Exception as exc:
                self._send_json(HTTPStatus.BAD_GATEWAY, {"ok": False, "error": str(exc)})

        def do_DELETE(self) -> None:
            if not self._check_loopback():
                return
            path = urllib.parse.urlparse(self.path).path
            if path == "/v1/stream/release":
                self._send_json(HTTPStatus.OK, {"ok": True})
                return
            self._send_json(HTTPStatus.NOT_FOUND, {"ok": False, "error": f"unknown route: {path}"})

    return _Handler


def create_ezviz_sidecar_http_server(
    host: str = "127.0.0.1",
    port: int = 18196,
    *,
    bridge: Any | None = None,
) -> ThreadingHTTPServer:
    if bridge is None:
        try:
            from .ezviz_bridge import EzvizBridgeDriver
        except ImportError:
            import sys as _sys
            from pathlib import Path as _Path

            _here = str(_Path(__file__).resolve().parent)
            if _here not in _sys.path:
                _sys.path.insert(0, _here)
            from ezviz_bridge import EzvizBridgeDriver  # type: ignore[no-redef]

        bridge = EzvizBridgeDriver()
    srv = EzvizSidecarServer((host, port), make_ezviz_sidecar_handler(bridge))
    srv._bridge = bridge  # type: ignore[attr-defined]
    return srv


def main() -> None:  # pragma: no cover
    parser = argparse.ArgumentParser(description="Standalone EZVIZ Sidecar Connector v1 for CatHub")
    parser.add_argument("--host", default=os.environ.get("EZVIZ_SIDECAR_HOST", "127.0.0.1"))
    parser.add_argument("--port", type=int, default=int(os.environ.get("EZVIZ_SIDECAR_PORT", "18196")))
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s [%(name)s] %(message)s")
    srv = create_ezviz_sidecar_http_server(args.host, args.port)

    def _handle_sig(_signum: int, _frame: Any) -> None:
        threading.Thread(target=srv.shutdown, daemon=True).start()

    signal.signal(signal.SIGTERM, _handle_sig)
    signal.signal(signal.SIGINT, _handle_sig)
    LOGGER.info("cathub-sidecar-ezviz listening on http://%s:%d", args.host, args.port)
    try:
        srv.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        srv.server_close()


if __name__ == "__main__":  # pragma: no cover
    main()
