"""Tier-2 HA-Free EZVIZ (萤石中国区) Bridge: local RTSP + patched pyezvizapi client PTZ/sleep/privacy."""

from __future__ import annotations

import json
import logging
import math
import os
import threading
import time
import urllib.error
import urllib.request
import urllib.parse
from typing import Any, Callable

LOGGER = logging.getLogger("sidecar_ezviz")

_FORBIDDEN_INTERNAL_PORTS = frozenset({1984, 8554, 18480})


class _NoRedirectHandler(urllib.request.HTTPRedirectHandler):
    def redirect_request(
        self,
        req: urllib.request.Request,
        fp: Any,
        code: int,
        msg: str,
        headers: Any,
        newurl: str,
    ) -> urllib.request.Request | None:
        raise urllib.error.HTTPError(req.full_url, code, f"HTTP redirect ({code}) forbidden", headers, fp)


_NO_REDIRECT_OPENER = urllib.request.build_opener(_NoRedirectHandler())


def build_rtsp_urls(*, brand: str = "hikvision_ezviz", ip: str = "", user: str = "admin", password: str = "") -> tuple[str, str]:
    host = ip.strip()
    if not host:
        raise ValueError("摄像头局域网 IP 不能为空")
    u_enc = urllib.parse.quote(user.strip() or "admin", safe="")
    p_enc = urllib.parse.quote(password, safe="")
    return (
        f"rtsp://{u_enc}:{p_enc}@{host}:554/h264/ch1/main/av_stream",
        f"rtsp://{u_enc}:{p_enc}@{host}:554/h264/ch1/sub/av_stream",
    )


def invert_ptz_direction(direction: int, *, pan_invert: bool = False, tilt_invert: bool = False) -> int:
    d = int(direction)
    if tilt_invert and d in (0, 1):
        return 1 - d
    if pan_invert and d in (2, 3):
        return 5 - d
    return d

# Map CatHub direction (0=UP, 1=DOWN, 2=LEFT, 3=RIGHT) to pyezvizapi PTZ strings
_DIR_NAMES = {0: "UP", 1: "DOWN", 2: "LEFT", 3: "RIGHT"}


def _strict_int(val: Any, *, field: str) -> int:
    if val is None or isinstance(val, bool) or not isinstance(val, (int, float, str)):
        raise ValueError(f"'{field}' must be an integer")
    if isinstance(val, float):
        if not math.isfinite(val) or not val.is_integer():
            raise ValueError(f"'{field}' must be a finite integer")
        return int(val)
    if isinstance(val, str):
        val = val.strip()
        if not val:
            raise ValueError(f"'{field}' must be an integer")
    try:
        return int(val)
    except (ValueError, TypeError, OverflowError) as exc:
        raise ValueError(f"'{field}' must be an integer") from exc


def _resolve_ha_relay_url(cfg: dict[str, Any]) -> str:
    return str(cfg.get("ha_relay_url") or os.environ.get("CATHUB_HA_RELAY_URL") or "").strip().rstrip("/")


class EzvizBridgeDriver:
    """Direct EZVIZ CN driver bypassing Home Assistant and 120-day open.ys7.com trial limits."""

    def __init__(
        self,
        *,
        token_saver: Callable[[str, str, dict[str, Any]], None] | None = None,
        default_feature_code_fn: Callable[[], str] | None = None,
    ) -> None:
        self._lock = threading.Lock()
        self._clients: dict[str, Any] = {}
        self._acct_locks: dict[str, threading.RLock] = {}
        self._timers: dict[str, threading.Timer] = {}
        self._ptz_gen: dict[str, int] = {}
        self._active_dir: dict[str, str] = {}
        self._warm_ts: dict[str, float] = {}
        self._token_saver = token_saver
        self._default_feature_code_fn = default_feature_code_fn

    def _account_lock(self, key: str) -> threading.RLock:
        with self._lock:
            lk = self._acct_locks.get(key)
            if lk is None:
                lk = threading.RLock()
                self._acct_locks[key] = lk
            return lk

    def _resolve_feature_code(self, token_dict: dict[str, Any] | None = None) -> str:
        if isinstance(token_dict, dict):
            fc = str(token_dict.get("feature_code") or "").strip()
            if fc:
                return fc
        if callable(self._default_feature_code_fn):
            try:
                fc_def = str(self._default_feature_code_fn() or "").strip()
                if fc_def:
                    return fc_def
            except Exception:
                pass
        return ""

    def _persist_token_if_changed(
        self,
        cli: Any,
        account: str,
        region_url: str,
        before_sid: str,
        before_rf: str,
    ) -> dict[str, Any]:
        if not hasattr(cli, "export_token"):
            return {}
        tok = cli.export_token()
        if not isinstance(tok, dict):
            return {}
        after_sid = str(tok.get("session_id") or "")
        after_rf = str(tok.get("rf_session_id") or "")
        if after_sid and (after_sid != before_sid or after_rf != before_rf):
            if callable(self._token_saver):
                try:
                    self._token_saver(account, region_url, dict(tok))
                except Exception as exc:
                    LOGGER.warning("Failed to persist refreshed EZVIZ session token: %s", exc)
        return tok

    def _post_ha_relay_json(
        self,
        relay_base: str,
        subpath: str,
        payload: dict[str, Any],
        timeout: float = 6.0,
    ) -> dict[str, Any]:
        import ipaddress

        parsed = urllib.parse.urlsplit(relay_base)
        if parsed.scheme.lower() not in ("http", "https") or not parsed.hostname or parsed.username or parsed.password:
            raise ValueError("Invalid EZVIZ relay URL")
        if parsed.port in _FORBIDDEN_INTERNAL_PORTS:
            raise ValueError(f"EZVIZ relay URL cannot target reserved port {parsed.port}")
        try:
            ip_raw = ipaddress.ip_address(parsed.hostname)
            ip = getattr(ip_raw, "ipv4_mapped", None) or ip_raw
            if ip.is_link_local or ip.is_multicast or ip.is_unspecified:
                raise ValueError(f"Forbidden EZVIZ relay IP: {parsed.hostname}")
        except ValueError as ip_exc:
            if "Forbidden" in str(ip_exc):
                raise
        raw = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        req = urllib.request.Request(
            f"{relay_base}{subpath}",
            data=raw,
            method="POST",
            headers={"Content-Type": "application/json", "Accept": "application/json"},
        )
        try:
            with _NO_REDIRECT_OPENER.open(req, timeout=timeout) as resp:
                status = int(getattr(resp, "status", 200))
                body = resp.read().decode("utf-8", errors="replace")
                if status >= 400:
                    raise RuntimeError(f"EZVIZ HA relay HTTP {status} on {subpath}")
                data = json.loads(body or "{}")
                return data if isinstance(data, dict) else {"ok": True, "data": data}
        except urllib.error.HTTPError as exc:
            detail = exc.read().decode("utf-8", errors="replace")
            try:
                err_obj = json.loads(detail)
                msg = str(err_obj.get("error") or err_obj.get("message") or detail)
            except Exception:
                msg = detail or str(exc.reason)
            LOGGER.warning("EZVIZ HA relay HTTP %s on %s", exc.code, subpath)
            raise RuntimeError(f"EZVIZ HA relay HTTP {exc.code} on {subpath}: {msg}") from exc
        except urllib.error.URLError as exc:
            LOGGER.warning("EZVIZ HA relay request error on %s: %s", subpath, exc.reason)
            raise RuntimeError(f"EZVIZ HA relay request failed on {subpath}: {exc.reason}") from exc

    def _get_or_login_client(
        self,
        account: str,
        password: str,
        region_url: str = "api.ys7.com",
        token_dict: dict[str, Any] | None = None,
        *,
        sms_code: str = "",
        allow_send_mfa: bool = False,
        force_relogin: bool = False,
    ) -> tuple[Any, dict[str, Any]]:
        try:
            from .pyezvizapi.client import EzvizClient
        except ImportError:
            from pyezvizapi.client import EzvizClient  # type: ignore[no-redef]

        eff_region = (region_url or "api.ys7.com").strip() or "api.ys7.com"
        key = f"{eff_region}:{account}"
        eff_fc = self._resolve_feature_code(token_dict)
        store_sid = str((token_dict or {}).get("session_id") or "")
        store_rf = str((token_dict or {}).get("rf_session_id") or "")

        with self._lock:
            cli = None if force_relogin else self._clients.get(key)
        if cli is not None and not sms_code:
            cur_tok = cli.export_token() if hasattr(cli, "export_token") else {}
            cur_sid = str((cur_tok or {}).get("session_id") or "")
            # Sync if SQLite store received a newer token externally (e.g. re-auth or handover)
            if store_sid and store_sid != cur_sid and store_sid != getattr(cli, "_seeded_store_sid", ""):
                cli._token.update(token_dict or {})
                if eff_fc:
                    cli._feature_code = eff_fc
                    cli._token["feature_code"] = eff_fc
                    cli._session.headers["featureCode"] = eff_fc
                cli._session.headers["sessionId"] = store_sid
                cli._seeded_store_sid = store_sid
            return cli, {}

        init_tok = dict(token_dict) if isinstance(token_dict, dict) and token_dict else None
        if init_tok is not None and eff_fc and not init_tok.get("feature_code"):
            init_tok["feature_code"] = eff_fc
        cli = EzvizClient(
            account=account,
            password=password,
            url=eff_region,
            token=init_tok,
            feature_code=eff_fc or None,
        )
        cli._seeded_store_sid = store_sid  # type: ignore[attr-defined]
        if hasattr(cli, "_session"):
            try:
                from requests.adapters import HTTPAdapter

                adapter = HTTPAdapter(pool_connections=4, pool_maxsize=8)
                cli._session.mount("https://", adapter)
                cli._session.mount("http://", adapter)
            except Exception:
                pass
        if isinstance(init_tok, dict) and init_tok.get("session_id") and not sms_code and not force_relogin:
            tok = cli.export_token() if hasattr(cli, "export_token") else dict(init_tok)
        else:
            try:
                tok = cli.login(sms_code or None, allow_send_mfa=allow_send_mfa)
            except TypeError:
                tok = cli.login(sms_code or None)
            self._persist_token_if_changed(cli, account, eff_region, store_sid, store_rf)
        with self._lock:
            self._clients[key] = cli
        return cli, tok if isinstance(tok, dict) else {}

    def authenticate_account(
        self,
        *,
        account: str,
        password: str,
        region_url: str = "api.ys7.com",
        sms_code: str = "",
        token_dict: dict[str, Any] | None = None,
        allow_send_mfa: bool = True,
    ) -> dict[str, Any]:
        """Authenticate or complete SMS MFA terminal binding for an EZVIZ account and return fresh token."""
        try:
            from .pyezvizapi.exceptions import EzvizAuthVerificationCode
        except ImportError:
            from pyezvizapi.exceptions import EzvizAuthVerificationCode  # type: ignore[no-redef]

        clean_acct = account.strip()
        clean_reg = region_url.strip() or "api.ys7.com"
        if not clean_acct or not password:
            raise ValueError("请填写萤石账号与密码")
        acct_lock = self._account_lock(f"{clean_reg}:{clean_acct}")
        with acct_lock:
            try:
                cli, tok = self._get_or_login_client(
                    clean_acct,
                    password,
                    clean_reg,
                    token_dict,
                    sms_code=sms_code.strip(),
                    allow_send_mfa=allow_send_mfa,
                    force_relogin=True,
                )
                exported = cli.export_token() if hasattr(cli, "export_token") else tok
                return {"ok": True, "mfa_required": False, "token": exported if isinstance(exported, dict) else {}}
            except EzvizAuthVerificationCode:
                return {
                    "ok": False,
                    "mfa_required": True,
                    "code": "ezviz_mfa_required",
                    "error": "已向萤石绑定手机发送短信验证码，请填入验证码后点击保存完成一次性终端绑定",
                }

    def warm_ptz_session(self, device: dict[str, Any]) -> None:
        """Keep EZVIZ TLS connection pool warm (~110ms RTT vs 2430ms cold TLS handshake)."""
        sec = device.get("secrets") or {}
        cfg = device.get("config") or {}
        account = str(sec.get("account", "")).strip()
        password = str(sec.get("password", ""))
        if not account or not password:
            return
        region_url = str(cfg.get("region_url", "api.ys7.com")).strip() or "api.ys7.com"
        key = f"{region_url}:{account}"
        now_m = time.monotonic()
        with self._lock:
            if (now_m - self._warm_ts.get(key, 0.0)) < 22.0:
                return
            self._warm_ts[key] = now_m
        try:
            cli, _ = self._get_or_login_client(account, password, region_url, sec.get("token"))
            if hasattr(cli, "_session") and hasattr(cli, "_url"):
                cli._session.head(cli._url("/"), timeout=3.0)
        except Exception:
            with self._lock:
                self._warm_ts.pop(key, None)

    def discover_account_cameras(
        self,
        *,
        account: str,
        password: str,
        region_url: str = "api.ys7.com",
        sms_code: str = "",
    ) -> dict[str, Any]:
        """Login to EZVIZ account during onboarding and list cameras."""
        clean_acct = account.strip()
        clean_reg = region_url.strip() or "api.ys7.com"
        with self._account_lock(f"{clean_reg}:{clean_acct}"):
            cli, tok = self._get_or_login_client(
                clean_acct,
                password,
                clean_reg,
                sms_code=sms_code.strip(),
                allow_send_mfa=not bool(sms_code.strip()),
                force_relogin=bool(sms_code.strip()),
            )
            before_tok = cli.export_token() if hasattr(cli, "export_token") else {}
            cams = cli.load_cameras()
            refreshed = self._persist_token_if_changed(
                cli,
                clean_acct,
                clean_reg,
                str(before_tok.get("session_id") or ""),
                str(before_tok.get("rf_session_id") or ""),
            )
        found: list[dict[str, Any]] = []
        for serial, info in (cams or {}).items():
            found.append(
                {
                    "serial": str(serial).upper(),
                    "name": str(info.get("name") or serial),
                    "local_ip": str(info.get("local_ip") or ""),
                    "status": info.get("status"),
                    "device_category": str(info.get("device_category") or ""),
                }
            )
        return {"ok": True, "token": refreshed or tok, "cameras": found}

    @staticmethod
    def build_local_streams(local_ip: str, verify_code: str) -> tuple[str, str]:
        """Build main (4K/2K) and sub (720p/360p) LAN RTSP URLs for an EZVIZ camera."""
        return build_rtsp_urls(brand="hikvision_ezviz", ip=local_ip, user="admin", password=verify_code)

    def ptz_control(
        self,
        device: dict[str, Any],
        *,
        action: str,
        direction: int,
        speed: int = 5,
        duration_sec: float | None = None,
        wait_stop: bool = False,
    ) -> dict[str, Any]:
        dir_val = _strict_int(direction, field="direction")
        speed_val = _strict_int(speed, field="speed")
        custom_dur: float | None = None
        if duration_sec is not None:
            if isinstance(duration_sec, bool) or not isinstance(duration_sec, (int, float)) or not math.isfinite(float(duration_sec)):
                raise ValueError("'duration_sec' must be a finite number")
            custom_dur = max(0.01, min(3.5, float(duration_sec)))
        sec = device.get("secrets") or {}
        cfg = device.get("config") or {}
        serial = str(cfg.get("serial", "")).upper()
        account = str(sec.get("account", ""))
        password = str(sec.get("password", ""))
        if (not account or not password) and serial and (relay_base := _resolve_ha_relay_url(cfg)):
            eff_dir = invert_ptz_direction(
                dir_val,
                pan_invert=bool(cfg.get("pan_invert", False)),
                tilt_invert=bool(cfg.get("tilt_invert", False)),
            )
            dname = _DIR_NAMES.get(eff_dir, "UP")
            ha_speed = max(1, min(7, speed_val))
            if action == "stop":
                with self._lock:
                    self._ptz_gen[serial] = self._ptz_gen.get(serial, 0) + 1
                    prev = self._timers.pop(serial, None)
                    stop_dir = self._active_dir.pop(serial, None) or dname
                    if prev:
                        prev.cancel()
                self._post_ha_relay_json(
                    relay_base,
                    "/api/services/ezviz_cn/ptz_control",
                    {"serial": serial, "direction": stop_dir, "action": "STOP", "speed": ha_speed},
                )
                return {"ok": True, "via": "ha_relay"}

            with self._lock:
                my_gen = self._ptz_gen.get(serial, 0) + 1
                self._ptz_gen[serial] = my_gen

            def _relay_stop(gen_id: int = my_gen, stop_d: str = dname) -> None:
                with self._lock:
                    if self._ptz_gen.get(serial) != gen_id:
                        return
                    self._active_dir.pop(serial, None)
                try:
                    self._post_ha_relay_json(
                        relay_base,
                        "/api/services/ezviz_cn/ptz_control",
                        {"serial": serial, "direction": stop_d, "action": "STOP", "speed": ha_speed},
                    )
                except Exception as exc:
                    LOGGER.debug("EZVIZ HA relay auto-stop failed on %s: %s", serial, exc)

            if action == "keepalive":
                with self._lock:
                    prev = self._timers.pop(serial, None)
                    cur_dir = self._active_dir.get(serial) or dname
                    if prev is not None:
                        prev.cancel()
                        t = threading.Timer(3.5, _relay_stop, kwargs={"gen_id": my_gen, "stop_d": cur_dir})
                        t.daemon = True
                        self._timers[serial] = t
                        t.start()
                        return {"ok": True, "via": "ha_relay", "keepalive": True}

            with self._lock:
                prev = self._timers.pop(serial, None)
                if prev:
                    prev.cancel()
                self._active_dir[serial] = dname
            self._post_ha_relay_json(
                relay_base,
                "/api/services/ezviz_cn/ptz_control",
                {"serial": serial, "direction": dname, "action": "START", "speed": ha_speed},
            )
            delay = custom_dur if custom_dur is not None else (0.10 if action == "nudge" else 3.5)

            if wait_stop and action == "nudge":
                time.sleep(delay)
                _relay_stop(my_gen, dname)
                return {"ok": True, "via": "ha_relay"}

            with self._lock:
                if self._ptz_gen.get(serial) != my_gen:
                    return {"ok": True, "via": "ha_relay"}
                prev = self._timers.pop(serial, None)
                if prev:
                    prev.cancel()
                t = threading.Timer(delay, _relay_stop, kwargs={"gen_id": my_gen, "stop_d": dname})
                t.daemon = (action != "nudge")
                self._timers[serial] = t
                t.start()
            return {"ok": True, "via": "ha_relay"}

        if not (serial and account and password):
            raise RuntimeError("萤石云账号或序列号未配置")

        try:
            from .pyezvizapi.exceptions import EzvizAuthTokenExpired, EzvizAuthVerificationCode
        except ImportError:
            from pyezvizapi.exceptions import EzvizAuthTokenExpired, EzvizAuthVerificationCode  # type: ignore[no-redef]

        region_url = str(cfg.get("region_url", "api.ys7.com")).strip() or "api.ys7.com"
        acct_lock = self._account_lock(f"{region_url}:{account}")
        eff_dir = invert_ptz_direction(
            dir_val,
            pan_invert=bool(cfg.get("pan_invert", False)),
            tilt_invert=bool(cfg.get("tilt_invert", False)),
        )
        dname = _DIR_NAMES.get(eff_dir, "UP")
        ez_speed = max(1, min(7, speed_val))

        def _invoke_ptz_with_persist(cmd_name: str, act_name: str) -> None:
            with acct_lock:
                cli, _ = self._get_or_login_client(account, password, region_url, sec.get("token"))
                before_tok = cli.export_token() if hasattr(cli, "export_token") else {}
                try:
                    cli.ptz_control(cmd_name, serial, act_name, ez_speed)
                except (EzvizAuthVerificationCode, EzvizAuthTokenExpired) as auth_exc:
                    raise RuntimeError(
                        "萤石云会话已过期且账号开启了终端安全验证，请在「设置 → 设备管理 → 编辑萤石相机」中获取并填写短信验证码重新绑定"
                    ) from auth_exc
                finally:
                    self._persist_token_if_changed(
                        cli,
                        account,
                        region_url,
                        str(before_tok.get("session_id") or ""),
                        str(before_tok.get("rf_session_id") or ""),
                    )

        if action == "stop":
            with self._lock:
                self._ptz_gen[serial] = self._ptz_gen.get(serial, 0) + 1
                prev = self._timers.pop(serial, None)
                stop_dir = self._active_dir.pop(serial, None) or dname
                if prev:
                    prev.cancel()
            # Live api.ys7.com rejects command="STOP" with meta.code=4; MUST send active direction (UP/DOWN/LEFT/RIGHT) + action="STOP"
            _invoke_ptz_with_persist(stop_dir, "STOP")
            return {"ok": True, "stop_direction": stop_dir}

        with self._lock:
            my_gen = self._ptz_gen.get(serial, 0) + 1
            self._ptz_gen[serial] = my_gen

        def _direct_stop(gen_id: int = my_gen, stop_d: str = dname) -> None:
            with self._lock:
                if self._ptz_gen.get(serial) != gen_id:
                    return
                self._active_dir.pop(serial, None)
            try:
                _invoke_ptz_with_persist(stop_d, "STOP")
            except Exception as exc:
                LOGGER.debug("EZVIZ direct PTZ auto-stop failed on %s: %s", serial, exc)

        if action == "keepalive":
            with self._lock:
                prev = self._timers.pop(serial, None)
                cur_dir = self._active_dir.get(serial) or dname
                if prev is not None:
                    prev.cancel()
                    t = threading.Timer(3.5, _direct_stop, kwargs={"gen_id": my_gen, "stop_d": cur_dir})
                    t.daemon = True
                    self._timers[serial] = t
                    t.start()
                    return {"ok": True, "keepalive": True}

        with self._lock:
            prev = self._timers.pop(serial, None)
            if prev:
                prev.cancel()
            self._active_dir[serial] = dname
        _invoke_ptz_with_persist(dname, "START")
        delay = custom_dur if custom_dur is not None else (0.02 if action == "nudge" else 3.5)

        if wait_stop and action == "nudge":
            time.sleep(delay)
            _direct_stop(my_gen, dname)
            return {"ok": True}

        with self._lock:
            if self._ptz_gen.get(serial) != my_gen:
                return {"ok": True}
            prev = self._timers.pop(serial, None)
            if prev:
                prev.cancel()
            t = threading.Timer(delay, _direct_stop, kwargs={"gen_id": my_gen, "stop_d": dname})
            t.daemon = (action != "nudge")
            self._timers[serial] = t
            t.start()
        return {"ok": True}

    def set_switch(self, device: dict[str, Any], *, switch_key: str, enable: bool) -> dict[str, Any]:
        """Toggle sleep, privacy mask, motion tracking, or IR LED on EZVIZ camera."""
        try:
            from .pyezvizapi.constants import DeviceSwitchType
        except ImportError:
            from pyezvizapi.constants import DeviceSwitchType  # type: ignore[no-redef]

        switch_map = {
            "sleep": getattr(DeviceSwitchType, "SLEEP", 21),
            "privacy": getattr(DeviceSwitchType, "PRIVACY", 7),
            "ir": getattr(DeviceSwitchType, "INFRARED_LIGHT", 10),
            "tracking": getattr(DeviceSwitchType, "MOBILE_TRACKING", 65),
        }
        if switch_key not in switch_map:
            raise ValueError(f"Unsupported EZVIZ switch: {switch_key}")

        sec = device.get("secrets") or {}
        cfg = device.get("config") or {}
        serial = str(cfg.get("serial", "")).upper()
        account = str(sec.get("account", ""))
        password = str(sec.get("password", ""))
        if not account or not password:
            relay_base = _resolve_ha_relay_url(cfg)
            ha_switches = cfg.get("ha_switches") or {}
            if (
                relay_base
                and isinstance(ha_switches, dict)
                and isinstance(ha_switches.get(switch_key), str)
            ):
                svc = "turn_on" if enable else "turn_off"
                self._post_ha_relay_json(
                    relay_base,
                    f"/api/services/switch/{svc}",
                    {"entity_id": ha_switches[switch_key]},
                )
                return {"ok": True, "switch": switch_key, "enable": bool(enable), "via": "ha_relay"}

        try:
            from .pyezvizapi.exceptions import EzvizAuthTokenExpired, EzvizAuthVerificationCode
        except ImportError:
            from pyezvizapi.exceptions import EzvizAuthTokenExpired, EzvizAuthVerificationCode  # type: ignore[no-redef]

        region_url = str(cfg.get("region_url", "api.ys7.com")).strip() or "api.ys7.com"
        with self._account_lock(f"{region_url}:{account}"):
            cli, _ = self._get_or_login_client(account, password, region_url, sec.get("token"))
            before_tok = cli.export_token() if hasattr(cli, "export_token") else {}
            try:
                cli.switch_status(serial, switch_map[switch_key], 1 if enable else 0)
            except (EzvizAuthVerificationCode, EzvizAuthTokenExpired) as auth_exc:
                raise RuntimeError(
                    "萤石云会话已过期且账号开启了终端安全验证，请在「设置 → 设备管理 → 编辑萤石相机」中获取并填写短信验证码重新绑定"
                ) from auth_exc
            finally:
                self._persist_token_if_changed(
                    cli,
                    account,
                    region_url,
                    str(before_tok.get("session_id") or ""),
                    str(before_tok.get("rf_session_id") or ""),
                )
        return {"ok": True, "switch": switch_key, "enable": bool(enable)}

    def set_day_night_mode(
        self,
        device: dict[str, Any],
        *,
        mode: str | int = "auto",
        sensitivity: int = 3,
    ) -> dict[str, Any]:
        """Set EZVIZ ICR day/night cut filter mode (`auto`=0, `day`=1, `night`=2) via `device_ICR_DSS`."""
        if mode is None or isinstance(mode, bool) or not isinstance(mode, (str, int)):
            raise ValueError(f"Unsupported EZVIZ day/night mode: {mode}")
        mode_lookup = {"auto": 0, "0": 0, "day": 1, "1": 1, "night": 2, "2": 2, "ir": 2}
        mode_val = mode if isinstance(mode, int) else mode_lookup.get(mode.strip().lower(), -1)
        if mode_val not in (0, 1, 2):
            raise ValueError(f"Unsupported EZVIZ day/night mode: {mode}")
        sens_val = max(1, min(3, _strict_int(sensitivity, field="sensitivity")))

        sec = device.get("secrets") or {}
        cfg = device.get("config") or {}
        serial = str(cfg.get("serial", "")).upper()
        account = str(sec.get("account", ""))
        password = str(sec.get("password", ""))
        mode_name = {0: "auto", 1: "day", 2: "night"}[mode_val]
        if (not account or not password) and serial and (relay_base := _resolve_ha_relay_url(cfg)):
            self._post_ha_relay_json(
                relay_base,
                "/api/services/ezviz_cn/set_day_night_mode",
                {"serial": serial, "mode": mode_val, "sensitivity": sens_val},
            )
            return {"ok": True, "mode": mode_name, "mode_code": mode_val, "sensitivity": sens_val, "via": "ha_relay"}

        if not (serial and account and password):
            raise RuntimeError("萤石云账号或序列号未配置")

        try:
            from .pyezvizapi.exceptions import EzvizAuthTokenExpired, EzvizAuthVerificationCode
        except ImportError:
            from pyezvizapi.exceptions import EzvizAuthTokenExpired, EzvizAuthVerificationCode  # type: ignore[no-redef]

        region_url = str(cfg.get("region_url", "api.ys7.com")).strip() or "api.ys7.com"
        payload_str = json.dumps(
            {
                "mode": mode_val,
                "sensitivity": sens_val,
                "autoTimeBegin": "00:00",
                "autoTimeEnd": "00:00",
            },
            separators=(",", ":"),
        )
        with self._account_lock(f"{region_url}:{account}"):
            cli, _ = self._get_or_login_client(account, password, region_url, sec.get("token"))
            before_tok = cli.export_token() if hasattr(cli, "export_token") else {}
            try:
                cli.set_device_config_by_key(serial, value=payload_str, key="device_ICR_DSS")
            except (EzvizAuthVerificationCode, EzvizAuthTokenExpired) as auth_exc:
                raise RuntimeError(
                    "萤石云会话已过期且账号开启了终端安全验证，请在「设置 → 设备管理 → 编辑萤石相机」中获取并填写短信验证码重新绑定"
                ) from auth_exc
            finally:
                self._persist_token_if_changed(
                    cli,
                    account,
                    region_url,
                    str(before_tok.get("session_id") or ""),
                    str(before_tok.get("rf_session_id") or ""),
                )
        return {"ok": True, "mode": mode_name, "mode_code": mode_val, "sensitivity": sens_val}
