"""Optional out-of-process PetKit Sidecar HTTP server & client (`cathub-sidecar-petkit`).

Clean-room commercial CatHub images (`CATHUB_CLEAN_ROOM=1`) omit reverse-engineered PetKit
and proprietary Agora packages from the core image, relying strictly on standard ONVIF/RTSP.
Users who wish to bridge PetKit smart feeders/litter boxes can run this sidecar container
and point CatHub core at `CATHUB_PETKIT_SIDECAR_URL=http://127.0.0.1:18195`.
"""

from __future__ import annotations

import argparse
import base64
import json
import logging
import math
import os
import signal
import struct
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timedelta, timezone
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any

LOGGER = logging.getLogger("sidecar_petkit")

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


class _SidecarWhepStub:
    sessions: dict[str, Any] = {}

    def __init__(self, client: Any = None) -> None:
        self._client = client
        self._qual_cache: tuple[float, dict[str, str]] = (0.0, {})

    def get_qualities(self) -> dict[str, str]:
        if self._client is None or not getattr(self._client, "base_url", ""):
            return {}
        now = time.monotonic()
        if (now - self._qual_cache[0]) < 2.5:
            return dict(self._qual_cache[1])
        try:
            h = self._client._request_json("GET", "/health", timeout=2.0, _allow_cred_retry=False)
            quals = h.get("qualities")
            if isinstance(quals, dict):
                clean = {str(k): str(v) for k, v in quals.items()}
                self._qual_cache = (now, clean)
                return dict(clean)
        except Exception:
            pass
        return dict(self._qual_cache[1])

    def active_device_ids(self) -> list[str]:
        if self._client is None or not getattr(self._client, "base_url", ""):
            return []
        try:
            h = self._client._request_json("GET", "/health", timeout=2.5, _allow_cred_retry=False)
            act = h.get("active_sessions")
            if isinstance(act, list):
                return [str(x) for x in act]
        except Exception:
            pass
        return []

    def has_active_session(self, device_id: str) -> bool:
        return str(device_id) in self.active_device_ids()


def wav_streaming_header(sample_rate: int = 16000, channels: int = 1) -> bytes:
    """44-byte streaming RIFF/WAVE header (`0xFFFFFFFF` unbounded size) for 16-bit PCM without Agora SDK."""
    byte_rate = sample_rate * channels * 2
    block_align = channels * 2
    return struct.pack(
        "<4sI4s4sIHHIIHH4sI",
        b"RIFF",
        0xFFFFFFFF,
        b"WAVE",
        b"fmt ",
        16,
        1,
        channels,
        sample_rate,
        byte_rate,
        block_align,
        16,
        b"data",
        0xFFFFFFFF,
    )


def petkit_audio_sidecar_url() -> str:
    return os.environ.get("CATHUB_PETKIT_AUDIO_URL", "").strip().rstrip("/")


def is_petkit_audio_enabled() -> bool:
    return bool(petkit_audio_sidecar_url())


def audio_health_status(whep_manager: Any) -> dict[str, Any]:
    return {
        "ok": True,
        "agora_sdk_available": False,
        "sidecar_url": petkit_audio_sidecar_url(),
        "enabled": is_petkit_audio_enabled(),
        "qualities": whep_manager.get_qualities() if whep_manager and hasattr(whep_manager, "get_qualities") else {},
    }


_UNSET_HA_STATES = frozenset({"unknown", "unavailable", ""})
_OFFLINE_HA_STATES = frozenset({"offline", "unavailable", "unknown", ""})


def _clean_ha_state(raw: Any) -> str | None:
    if raw is None:
        return None
    val = str(raw).strip()
    if val.lower() in _UNSET_HA_STATES:
        return None
    return val


def _parse_ha_int(raw: Any) -> int | None:
    val = _clean_ha_state(raw)
    if val is None:
        return None
    try:
        return int(val)
    except ValueError:
        try:
            num = float(val)
            return int(num) if math.isfinite(num) else None
        except ValueError:
            return None


def _parse_ha_float(raw: Any) -> float | None:
    val = _clean_ha_state(raw)
    if val is None:
        return None
    try:
        num = float(val)
        return num if math.isfinite(num) else None
    except ValueError:
        return None


def _parse_ha_bool(raw: Any) -> bool:
    if raw is None:
        return False
    return str(raw).strip().lower() == "on"


def _derive_ha_entity_slug(ha_entities: dict[str, Any]) -> str:
    te_eid = ha_entities.get("times_eaten")
    if isinstance(te_eid, str) and te_eid.startswith("sensor.") and te_eid.endswith("_times_eaten"):
        return te_eid.removeprefix("sensor.").removesuffix("_times_eaten")
    st_eid = ha_entities.get("status")
    if isinstance(st_eid, str) and st_eid.startswith("sensor.") and st_eid.endswith("_device_status"):
        return st_eid.removeprefix("sensor.").removesuffix("_device_status")
    return ""


def parse_ha_states_to_petkit_snapshot(
    states: list[dict[str, Any]],
    bindings: list[dict[str, Any]],
    *,
    relay_base: str = "",
) -> dict[str, dict[str, Any]]:
    """Translate Home Assistant `/api/states` list into `PetkitBridgeDriver`-compatible telemetry snapshot."""
    state_by_id: dict[str, dict[str, Any]] = {}
    for st in states:
        if not isinstance(st, dict):
            continue
        eid = st.get("entity_id")
        if isinstance(eid, str) and eid:
            state_by_id[eid] = st

    snap: dict[str, dict[str, Any]] = {}
    for dev in bindings:
        if not isinstance(dev, dict):
            continue
        cfg = dev.get("config")
        if not isinstance(cfg, dict):
            cfg = {}
        dev_id_str = str(dev.get("device_id") or "").strip()
        ha_switches = cfg.get("ha_switches")
        if (
            dev_id_str
            and isinstance(ha_switches, dict)
            and any(isinstance(eid, str) and eid in state_by_id for eid in ha_switches.values())
        ):
            snap[dev_id_str] = {
                "online": True,
                "switches": {
                    k: _parse_ha_bool(state_by_id[eid].get("state"))
                    for k, eid in ha_switches.items()
                    if isinstance(eid, str) and eid in state_by_id
                },
            }

        pk_id = str(cfg.get("petkit_device_id") or dev_id_str).strip()
        ha_entities = cfg.get("ha_entities")
        if not pk_id or not isinstance(ha_entities, dict) or not ha_entities:
            continue

        slug = _derive_ha_entity_slug(ha_entities)
        eat_img_eid = ha_entities.get("last_eat_event") or (f"image.{slug}_last_eat_event" if slug else "")
        db_eid = ha_entities.get("dish_before") or (f"image.{slug}_dish_before" if slug else "")
        da_eid = ha_entities.get("dish_after") or (f"image.{slug}_dish_after" if slug else "")
        feed_eid = ha_entities.get("feeding") or (f"binary_sensor.{slug}_feeding" if slug else "")
        cand_eids = list(ha_entities.values()) + [eat_img_eid, db_eid, da_eid, feed_eid]
        if not any(isinstance(eid, str) and eid in state_by_id for eid in cand_eids):
            continue

        def _raw_for(key: str) -> Any:
            eid = ha_entities.get(key)
            if not isinstance(eid, str) or eid not in state_by_id:
                return None
            return state_by_id[eid].get("state")

        eff_relay = (relay_base or _resolve_ha_relay_url(cfg)).rstrip("/")

        def _img_url_and_ts(ent_id: str) -> tuple[str, float | None]:
            if not ent_id or ent_id not in state_by_id:
                return ("", None)
            st_obj = state_by_id[ent_id]
            ts_val: float | None = None
            raw_st = _clean_ha_state(st_obj.get("state"))
            if raw_st:
                try:
                    iso = f"{raw_st[:-1]}+00:00" if raw_st.endswith("Z") else raw_st
                    dt = datetime.fromisoformat(iso)
                    if dt.tzinfo is None:
                        dt = dt.replace(tzinfo=timezone(timedelta(hours=8)))
                    ts_val = dt.timestamp()
                except (ValueError, TypeError):
                    ts_val = None
            attrs = st_obj.get("attributes")
            pic = str((attrs if isinstance(attrs, dict) else {}).get("entity_picture") or "").strip()
            if pic.startswith(("http://", "https://")):
                url = pic
            elif pic.startswith("/") and eff_relay:
                url = f"{eff_relay}/ha{pic}"
            else:
                url = ""
            return (url, ts_val)

        status_eid = ha_entities.get("status")
        if isinstance(status_eid, str) and status_eid in state_by_id:
            status_val = str(state_by_id[status_eid].get("state") or "").strip().lower()
            online = status_val not in _OFFLINE_HA_STATES
        else:
            online = True

        item: dict[str, Any] = {
            "online": online,
            "occupied": _parse_ha_bool(_raw_for("occupied")),
            "times_used": _parse_ha_int(_raw_for("times_used")),
            "last_weight_kg": _parse_ha_float(_raw_for("last_weight_kg")),
            "last_duration_sec": _parse_ha_float(_raw_for("last_duration_sec")),
            "last_used_by": _clean_ha_state(_raw_for("last_used_by")),
            "times_eaten": _parse_ha_int(_raw_for("times_eaten")),
            "avg_eating_time": _parse_ha_float(_raw_for("avg_eating_time")),
            "times_dispensed": _parse_ha_int(_raw_for("times_dispensed")),
            "food_low": _parse_ha_bool(_raw_for("food_low")),
            "wastebin_full": _parse_ha_bool(_raw_for("wastebin_full")),
            "water_lack": _parse_ha_bool(_raw_for("water_lack")),
        }

        eat_url, eat_ts = _img_url_and_ts(eat_img_eid if isinstance(eat_img_eid, str) else "")
        if eat_url:
            item["last_eat_event_url"] = eat_url
        if eat_ts is not None:
            item["eat_event_ts"] = eat_ts

        db_url, _ = _img_url_and_ts(db_eid if isinstance(db_eid, str) else "")
        if db_url:
            item["dish_before_url"] = db_url

        da_url, _ = _img_url_and_ts(da_eid if isinstance(da_eid, str) else "")
        if da_url:
            item["dish_after_url"] = da_url

        if isinstance(feed_eid, str) and feed_eid in state_by_id:
            item["feeding_active"] = _parse_ha_bool(state_by_id[feed_eid].get("state"))

        light_eid = ha_entities.get("light")
        if isinstance(light_eid, str) and light_eid in state_by_id:
            item["light"] = _parse_ha_bool(_raw_for("light"))

        snap[pk_id] = item
    return snap


def _resolve_ha_relay_url(dev_cfg: dict[str, Any]) -> str:
    return str(dev_cfg.get("ha_relay_url") or os.environ.get("CATHUB_HA_RELAY_URL") or "").strip().rstrip("/")


class PetkitSidecarHttpClient:
    """Drop-in HTTP proxy matching `PetkitBridgeDriver` without importing `pypetkitapi` or `agora`."""

    is_sidecar = True
    whep = _SidecarWhepStub()

    def __init__(self, base_url: str = "", *, timeout: float = 18.0) -> None:
        self.base_url = (base_url or "").strip().rstrip("/")
        self.timeout = float(timeout)
        self.whep = _SidecarWhepStub(self)
        self._cached_creds: dict[str, str] | None = None
        self._bindings: list[dict[str, Any]] = []
        self._binding_map: dict[str, dict[str, Any]] = {}
        self._ptz_gen: dict[str, int] = {}
        self._ptz_timers: dict[str, threading.Timer] = {}
        self._litter_ptz_timers = self._ptz_timers
        self._ptz_timer_lock = threading.Lock()

    def set_device_bindings(self, bindings: list[dict[str, Any]] | dict[str, Any]) -> None:
        if isinstance(bindings, dict):
            norm_list: list[dict[str, Any]] = []
            for k, v in bindings.items():
                did = str(k).strip()
                if isinstance(v, dict):
                    item = dict(v)
                    item.setdefault("device_id", did)
                    norm_list.append(item)
                else:
                    pk_id = str(v or did).strip()
                    prev = self._binding_map.get(did) or self._binding_map.get(pk_id) or {}
                    prev_cfg = dict(prev.get("config")) if isinstance(prev.get("config"), dict) else {}
                    if pk_id:
                        prev_cfg["petkit_device_id"] = pk_id
                    norm_list.append({**prev, "device_id": did, "config": prev_cfg})
            self._bindings = norm_list
        else:
            self._bindings = [dict(b) for b in bindings if isinstance(b, dict)]
        bmap: dict[str, dict[str, Any]] = {}
        for dev in self._bindings:
            did = str(dev.get("device_id") or "").strip()
            cfg = dev.get("config")
            pk_id = str(cfg.get("petkit_device_id") or "").strip() if isinstance(cfg, dict) else ""
            if did:
                bmap[did] = dev
            if pk_id:
                bmap[pk_id] = dev
        self._binding_map = bmap

    def _require_url(self) -> str:
        if not self.base_url:
            raise RuntimeError("小佩独立桥接插件未启用（请启动 cathub-sidecar-petkit 并配置 CATHUB_PETKIT_SIDECAR_URL）")
        return self.base_url

    def _push_cached_creds(self) -> bool:
        if not self.base_url or not self._cached_creds:
            return False
        try:
            self._request_json(
                "POST",
                "/api/petkit/credentials",
                self._cached_creds,
                timeout=8.0,
                _allow_cred_retry=False,
            )
            return True
        except Exception:
            return False

    def _request_json(
        self,
        method: str,
        path: str,
        payload: dict[str, Any] | None = None,
        *,
        timeout: float | None = None,
        _allow_cred_retry: bool = True,
    ) -> dict[str, Any]:
        base = self._require_url()
        raw = json.dumps(payload, ensure_ascii=False).encode("utf-8") if payload is not None else None
        headers = {"Accept": "application/json"}
        if raw is not None:
            headers["Content-Type"] = "application/json"
        req = urllib.request.Request(f"{base}{path}", data=raw, method=method, headers=headers)
        try:
            with urllib.request.urlopen(req, timeout=timeout or self.timeout) as resp:
                data = json.loads(resp.read().decode("utf-8") or "{}")
                return data if isinstance(data, dict) else {"ok": True, "data": data}
        except urllib.error.HTTPError as exc:
            detail = exc.read().decode("utf-8", errors="replace")
            try:
                err_obj = json.loads(detail)
                msg = str(err_obj.get("error") or detail)
            except Exception:
                msg = detail or str(exc)
            if (
                _allow_cred_retry
                and path != "/api/petkit/credentials"
                and self._cached_creds
                and any(tok in msg for tok in ("not configured", "未就绪", "未配置"))
                and self._push_cached_creds()
            ):
                return self._request_json(method, path, payload, timeout=timeout, _allow_cred_retry=False)
            raise RuntimeError(f"PetKit sidecar HTTP {exc.code}: {msg}") from exc

    def configure_credentials(
        self,
        *,
        username: str,
        password: str,
        region: str = "CN",
        timezone: str = "Asia/Shanghai",
    ) -> None:
        if username.strip() and password:
            self._cached_creds = {
                "username": username.strip(),
                "password": password,
                "region": region.strip() or "CN",
                "timezone": timezone.strip() or "Asia/Shanghai",
            }
        if not self.base_url or not self._cached_creds:
            return
        try:
            self._request_json(
                "POST",
                "/api/petkit/credentials",
                self._cached_creds,
                timeout=8.0,
                _allow_cred_retry=False,
            )
        except Exception as exc:
            LOGGER.debug("PetKit sidecar credential sync deferred: %s", exc)

    def discover_account(
        self,
        *,
        username: str,
        password: str,
        region: str = "CN",
        timezone: str = "Asia/Shanghai",
    ) -> dict[str, Any]:
        return self._request_json(
            "POST",
            "/api/petkit/discover",
            {
                "username": username,
                "password": password,
                "region": region,
                "timezone": timezone,
            },
            timeout=25.0,
        )

    def fetch_telemetry_snapshot(self) -> dict[str, dict[str, Any]]:
        out: dict[str, dict[str, Any]] = {}
        if self.base_url:
            try:
                res = self._request_json("GET", "/api/petkit/telemetry", timeout=15.0)
                if res.get("configured") is False and self._cached_creds and self._push_cached_creds():
                    res = self._request_json("GET", "/api/petkit/telemetry", timeout=15.0, _allow_cred_retry=False)
                snap = res.get("snapshot")
                if isinstance(snap, dict):
                    out.update(snap)
                else:
                    data = res.get("data")
                    if isinstance(data, list):
                        out.update(parse_ha_states_to_petkit_snapshot(data, self._bindings, relay_base=self.base_url))
            except Exception as exc:
                LOGGER.debug("PetKit sidecar telemetry skipped: %s", exc)

        # Preserve optional HA switch sync (e.g., EZVIZ switches) when CATHUB_HA_RELAY_URL differs from local sidecar
        sw_bindings = [b for b in self._bindings if isinstance((b.get("config") or {}).get("ha_switches"), dict)]
        if sw_bindings:
            relay_base = _resolve_ha_relay_url(sw_bindings[0].get("config") or {})
            relay_root = relay_base[:-3] if relay_base.endswith("/ha") else relay_base
            if relay_root and relay_root != self.base_url:
                try:
                    req = urllib.request.Request(
                        f"{relay_root}/api/petkit/telemetry",
                        method="GET",
                        headers={"Accept": "application/json"},
                    )
                    with urllib.request.urlopen(req, timeout=6.0) as resp:
                        r_obj = json.loads(resp.read().decode("utf-8") or "{}")
                    r_data = r_obj.get("data") if isinstance(r_obj, dict) else (r_obj if isinstance(r_obj, list) else None)
                    if isinstance(r_data, list):
                        sw_snap = parse_ha_states_to_petkit_snapshot(r_data, sw_bindings, relay_base=relay_root)
                        for k, v in sw_snap.items():
                            out.setdefault(k, v)
                except Exception as exc:
                    LOGGER.debug("HA switch relay telemetry skipped: %s", exc)
        return out

    def fetch_media_bytes(self, url: str, *, max_bytes: int = 5 * 1024 * 1024) -> bytes | None:
        if not self.base_url or not isinstance(url, str):
            return None
        clean_url = url.strip()
        parsed = urllib.parse.urlparse(clean_url)
        if parsed.scheme.lower() not in ("http", "https") or not parsed.hostname:
            return None
        if isinstance(max_bytes, bool) or not isinstance(max_bytes, int) or max_bytes <= 0:
            return None
        clamped_max = max(1024, min(int(max_bytes), 10 * 1024 * 1024))
        if clean_url.startswith(f"{self.base_url}/ha/api/image_proxy/"):
            try:
                req = urllib.request.Request(clean_url, method="GET")
                with urllib.request.urlopen(req, timeout=min(self.timeout, 12.0)) as resp:
                    raw = resp.read(clamped_max + 1)
                if not raw or len(raw) > clamped_max:
                    return None
                return bytes(raw)
            except Exception as exc:
                LOGGER.debug("PetKit HA image_proxy fetch_media_bytes skipped: %s", exc)
                return None
        try:
            res = self._request_json(
                "POST",
                "/api/petkit/fetch_media",
                {"url": clean_url, "max_bytes": clamped_max},
                timeout=min(self.timeout, 15.0),
            )
            if not res.get("ok"):
                return None
            b64 = res.get("b64")
            if not isinstance(b64, str) or not b64:
                return None
            raw = base64.b64decode(b64.encode("ascii"), validate=True)
            if not raw or len(raw) > clamped_max:
                return None
            return raw
        except Exception as exc:
            LOGGER.debug("PetKit sidecar fetch_media_bytes skipped: %s", exc)
            return None

    def create_whep_answer(self, device_id: str, offer_sdp: str, *, default_sd: bool = False) -> tuple[str, str]:
        payload: dict[str, Any] = {"offer_sdp": offer_sdp}
        if default_sd:
            payload["default_sd"] = True
        res = self._request_json(
            "POST",
            f"/api/petkit/whep/{urllib.parse.quote(str(device_id), safe='')}",
            payload,
            timeout=22.0,
        )
        sid = str(res.get("session_id") or "sid_0")
        ans = str(res.get("answer_sdp") or "")
        if not ans:
            raise RuntimeError("PetKit sidecar returned empty WHEP SDP answer")
        return sid, ans

    def has_active_whep_session(self, device_id: str) -> bool:
        return self.whep.has_active_session(str(device_id))

    def close_whep_session(self, device_id: str, session_id: str | None = None) -> None:
        if not self.base_url:
            return
        did_q = urllib.parse.quote(str(device_id), safe="")
        suffix = f"/{urllib.parse.quote(str(session_id), safe='')}" if session_id else ""
        try:
            self._request_json("DELETE", f"/api/petkit/whep/{did_q}{suffix}", timeout=8.0)
        except Exception as exc:
            LOGGER.debug("PetKit sidecar close_whep_session ignored: %s", exc)

    def _post_ha_relay_json(
        self,
        relay_base: str,
        subpath: str,
        payload: dict[str, Any],
        timeout: float = 10.0,
    ) -> dict[str, Any]:
        import ipaddress

        parsed = urllib.parse.urlsplit(relay_base)
        if parsed.scheme.lower() not in ("http", "https") or not parsed.hostname or parsed.username or parsed.password:
            raise ValueError("Invalid PetKit relay URL")
        if parsed.port in _FORBIDDEN_INTERNAL_PORTS:
            raise ValueError(f"PetKit relay URL cannot target reserved port {parsed.port}")
        try:
            ip_raw = ipaddress.ip_address(parsed.hostname)
            ip = getattr(ip_raw, "ipv4_mapped", None) or ip_raw
            if ip.is_link_local or ip.is_multicast or ip.is_unspecified:
                raise ValueError(f"Forbidden PetKit relay IP: {parsed.hostname}")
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
                    raise RuntimeError(f"PetKit HA relay HTTP {status} on {subpath}")
                data = json.loads(body or "{}")
                return data if isinstance(data, dict) else {"ok": True, "data": data}
        except urllib.error.HTTPError as exc:
            detail = exc.read().decode("utf-8", errors="replace")
            try:
                err_obj = json.loads(detail)
                msg = str(err_obj.get("error") or err_obj.get("message") or detail)
            except Exception:
                msg = detail or str(exc.reason)
            LOGGER.warning("PetKit HA relay HTTP %s on %s", exc.code, subpath)
            raise RuntimeError(f"PetKit HA relay HTTP {exc.code} on {subpath}: {msg}") from exc
        except urllib.error.URLError as exc:
            LOGGER.warning("PetKit HA relay request error on %s: %s", subpath, exc.reason)
            raise RuntimeError(f"PetKit HA relay request failed on {subpath}: {exc.reason}") from exc

    def _execute_ha_relay_action(
        self,
        pk_id: str,
        dev_cfg: dict[str, Any],
        relay_base: str,
        action: str,
        params: dict[str, Any],
    ) -> dict[str, Any]:
        ha_ent = dev_cfg.get("ha_entities") or {}
        pk_q = urllib.parse.quote(str(pk_id), safe="")

        if action == "litter_ptz":
            raw_mode = params.get("mode")
            if raw_mode is not None and not isinstance(raw_mode, str):
                raise ValueError("'mode' must be a string")
            mode = str(raw_mode or "outward").strip().lower()

            timer_sec = 0.0
            if mode == "outward":
                ptz_body = {"ptz_type": 1, "ptz_dir": -1}
                timer_sec = 7.5
            elif mode == "inward":
                ptz_body = {"ptz_type": 1, "ptz_dir": 1}
                timer_sec = 7.5
            elif mode == "nudge_left":
                raw_dur = params.get("duration_sec")
                if raw_dur is None:
                    ptz_body = {"ptz_type": 0, "ptz_dir": -1}
                else:
                    if isinstance(raw_dur, bool):
                        raise ValueError("'duration_sec' must be a number")
                    dur_val = float(raw_dur)
                    if not math.isfinite(dur_val):
                        dur_val = 0.25
                    ptz_body = {"ptz_type": 1, "ptz_dir": -1}
                    timer_sec = max(0.15, min(3.0, dur_val))
            elif mode == "nudge_right":
                raw_dur = params.get("duration_sec")
                if raw_dur is None:
                    ptz_body = {"ptz_type": 0, "ptz_dir": 1}
                else:
                    if isinstance(raw_dur, bool):
                        raise ValueError("'duration_sec' must be a number")
                    dur_val = float(raw_dur)
                    if not math.isfinite(dur_val):
                        dur_val = 0.25
                    ptz_body = {"ptz_type": 1, "ptz_dir": 1}
                    timer_sec = max(0.15, min(3.0, dur_val))
            elif mode in ("left", "step_left"):
                ptz_body = {"ptz_type": 0, "ptz_dir": -1}
            elif mode in ("right", "step_right"):
                ptz_body = {"ptz_type": 0, "ptz_dir": 1}
            elif mode == "step":
                raw_dir = params.get("dir", 0)
                if isinstance(raw_dir, bool) or raw_dir is None:
                    raise ValueError("'dir' must be an integer")
                ptz_body = {"ptz_type": 0, "ptz_dir": int(raw_dir)}
            elif mode == "start":
                raw_dir = params.get("dir", -1)
                if isinstance(raw_dir, bool) or raw_dir is None:
                    raise ValueError("'dir' must be an integer")
                d = -1 if int(raw_dir) < 0 else 1
                ptz_body = {"ptz_type": 1, "ptz_dir": d}
                timer_sec = 8.0
            elif mode == "stop":
                ptz_body = {"ptz_type": 1, "ptz_dir": 0}
            elif mode == "flip":
                ptz_body = {"ptz_type": 2, "ptz_dir": 0}
            else:
                raise ValueError(f"Unsupported litter_ptz mode: {mode}")

            with self._ptz_timer_lock:
                my_gen = self._ptz_gen.get(pk_id, 0) + 1
                self._ptz_gen[pk_id] = my_gen
                old_timer = self._ptz_timers.pop(pk_id, None)
                if old_timer:
                    old_timer.cancel()

            resp = self._post_ha_relay_json(relay_base, f"/api/petkit/ptz/{pk_q}", ptz_body)
            if isinstance(resp, dict) and resp.get("ok") is False:
                if mode == "stop":
                    return {
                        "ok": True,
                        "mode": mode,
                        "stopped_idle": True,
                        "via": "ha_relay",
                        "result": resp,
                    }
                if bool(params.get("wake_retry")):
                    raw_max = params.get("wake_max_retries", 7)
                    max_retries = max(1, min(10, int(7 if raw_max is None else raw_max)))
                    raw_iv = params.get("wake_retry_interval_sec", 1.0)
                    iv_val = float(1.0 if raw_iv is None else raw_iv)
                    if not math.isfinite(iv_val):
                        iv_val = 1.0
                    retry_interval = max(0.01, min(2.5, iv_val))
                    for _attempt in range(1, max_retries + 1):
                        time.sleep(retry_interval)
                        with self._ptz_timer_lock:
                            if self._ptz_gen.get(pk_id) != my_gen:
                                return {
                                    "ok": True,
                                    "mode": mode,
                                    "superseded": True,
                                    "via": "ha_relay",
                                }
                        resp = self._post_ha_relay_json(relay_base, f"/api/petkit/ptz/{pk_q}", ptz_body)
                        if not (isinstance(resp, dict) and resp.get("ok") is False):
                            break
                if isinstance(resp, dict) and resp.get("ok") is False:
                    raise RuntimeError("请先切到猫厕所画面唤醒视频流后再转云台")

            if timer_sec > 0.0:
                def _auto_stop_ptz(expected_gen: int = my_gen) -> None:
                    with self._ptz_timer_lock:
                        if self._ptz_gen.get(pk_id) != expected_gen:
                            return
                        self._ptz_timers.pop(pk_id, None)
                    try:
                        self._post_ha_relay_json(
                            relay_base,
                            f"/api/petkit/ptz/{pk_q}",
                            {"ptz_type": 1, "ptz_dir": 0},
                        )
                    except Exception as exc:
                        LOGGER.debug("PetKit HA relay PTZ auto-stop failed on %s: %s", pk_id, exc)

                with self._ptz_timer_lock:
                    if self._ptz_gen.get(pk_id) == my_gen:
                        prev = self._ptz_timers.pop(pk_id, None)
                        if prev:
                            prev.cancel()
                        t = threading.Timer(timer_sec, _auto_stop_ptz)
                        t.daemon = True
                        self._ptz_timers[pk_id] = t
                        t.start()
            return {**(resp if isinstance(resp, dict) else {}), "ok": True, "mode": mode, "via": "ha_relay"}

        if action in ("clean_litter", "litter_scoop"):
            eid = ha_ent.get("scoop_button")
            if not isinstance(eid, str) or not eid.strip():
                raise ValueError("Missing ha_entities.scoop_button")
            res = self._post_ha_relay_json(relay_base, "/api/services/button/press", {"entity_id": eid})
            return {"ok": True, "action": action, "via": "ha_relay", "result": res}

        if action in ("level_litter", "litter_level"):
            eid = ha_ent.get("level_button")
            if not isinstance(eid, str) or not eid.strip():
                raise ValueError("Missing ha_entities.level_button")
            res = self._post_ha_relay_json(relay_base, "/api/services/button/press", {"entity_id": eid})
            return {"ok": True, "action": action, "via": "ha_relay", "result": res}

        if action == "litter_light":
            eid = ha_ent.get("light")
            if not isinstance(eid, str) or not eid.strip():
                raise ValueError("Missing ha_entities.light")
            svc = ("turn_on" if params.get("enable") else "turn_off") if "enable" in params else "toggle"
            res = self._post_ha_relay_json(relay_base, f"/api/services/light/{svc}", {"entity_id": eid})
            return {"ok": True, "action": action, "via": "ha_relay", "result": res}

        if action == "feeder_feed":
            eid = ha_ent.get("manual_feed_text")
            if not isinstance(eid, str) or not eid.strip():
                raise ValueError("Missing ha_entities.manual_feed_text")
            grams = int(params.get("grams", 10))
            res = self._post_ha_relay_json(
                relay_base,
                "/api/services/text/set_value",
                {"entity_id": eid, "value": str(grams)},
            )
            return {"ok": True, "action": action, "grams": grams, "via": "ha_relay", "result": res}

        if action in ("set_quality", "petkit_quality"):
            q = str(params.get("quality", "sd")).lower()
            res = self._post_ha_relay_json(
                relay_base,
                f"/api/petkit/quality/{pk_q}",
                {"quality": q, "restart": True},
            )
            return {"ok": True, "action": action, "quality": q, "via": "ha_relay", "result": res}

        raise ValueError(f"Unsupported HA relay action: {action}")

    def execute_action(self, device_id: str, action: str, params: dict[str, Any] | None = None) -> dict[str, Any]:
        clean_params = dict(params or {})
        dev = self._binding_map.get(str(device_id)) or {}
        dev_cfg = dev.get("config") or {}
        target_id = str(dev_cfg.get("petkit_device_id") or device_id)
        relay_base = _resolve_ha_relay_url(dev_cfg)
        if relay_base and (not self.base_url or bool(dev_cfg.get("ha_relay_url"))):
            return self._execute_ha_relay_action(target_id, dev_cfg, relay_base, action, clean_params)

        did_q = urllib.parse.quote(target_id, safe="")
        res = self._request_json(
            "POST",
            f"/api/petkit/action/{did_q}",
            {"action": action, "params": clean_params},
            timeout=20.0,
            _allow_cred_retry=action != "feeder_feed",
        )
        inner = res.get("result")
        return inner if isinstance(inner, dict) else res

    def shutdown(self) -> None:
        with self._ptz_timer_lock:
            for k in list(self._ptz_gen.keys()):
                self._ptz_gen[k] += 1
            for t in self._ptz_timers.values():
                t.cancel()
            self._ptz_timers.clear()
        return None


class PetkitSidecarServer(ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True


_SidecarHTTPServer = PetkitSidecarServer

try:
    from .community_petkit import COMMUNITY_DEVICE_PLUGINS, PETKIT_CAPABILITY_TRAITS, PETKIT_CONFIG_FORM_SCHEMA
except ImportError:
    from community_petkit import (  # type: ignore[no-redef]
        COMMUNITY_DEVICE_PLUGINS,
        PETKIT_CAPABILITY_TRAITS,
        PETKIT_CONFIG_FORM_SCHEMA,
    )

PETKIT_SIDECAR_MANIFEST: dict[str, Any] = {
    "ok": True,
    "schema_version": 1,
    "connector_id": "petkit",
    "provider": "petkit",
    "name": "PetKit Smart Devices Sidecar",
    "version": "1.0",
    "capabilities": dict(PETKIT_CAPABILITY_TRAITS),
    "config_form_schema": list(PETKIT_CONFIG_FORM_SCHEMA),
    "device_plugins": [p.to_dict() for p in COMMUNITY_DEVICE_PLUGINS],
}


def make_petkit_sidecar_handler(bridge: Any) -> type[BaseHTTPRequestHandler]:
    """Build HTTP request handler exposing `PetkitBridgeDriver` as an isolated loopback microservice."""
    binding_id_map: dict[str, str] = {}
    binding_lock = threading.Lock()

    def _resolve_bound_id(raw_id: str) -> str:
        clean = str(raw_id or "").strip()
        with binding_lock:
            return binding_id_map.get(clean, clean)

    class _SidecarRequestHandler(BaseHTTPRequestHandler):
        def log_message(self, fmt: str, *args: Any) -> None:  # pragma: no cover
            LOGGER.debug("Sidecar HTTP: " + fmt, *args)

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
                whep_mgr = getattr(bridge, "whep", None)
                quals = whep_mgr.get_qualities() if whep_mgr is not None and hasattr(whep_mgr, "get_qualities") else {}
                act = whep_mgr.active_device_ids() if whep_mgr is not None and hasattr(whep_mgr, "active_device_ids") else []
                self._send_json(
                    HTTPStatus.OK,
                    {
                        "ok": True,
                        "service": "cathub-sidecar-petkit",
                        "configured": bool(getattr(bridge, "_creds", True)),
                        "qualities": quals,
                        "active_sessions": act,
                    },
                )
                return
            if path in ("/v1/manifest", "/api/plugin/manifest"):
                self._send_json(HTTPStatus.OK, json.loads(json.dumps(PETKIT_SIDECAR_MANIFEST, ensure_ascii=False)))
                return
            if path in ("/v1/snapshot", "/api/petkit/telemetry", "/api/plugin/telemetry"):
                try:
                    snap = bridge.fetch_telemetry_snapshot()
                    self._send_json(
                        HTTPStatus.OK,
                        {
                            "ok": True,
                            "configured": bool(getattr(bridge, "_creds", True)),
                            "snapshot": snap,
                        },
                    )
                except Exception as exc:
                    self._send_json(HTTPStatus.BAD_GATEWAY, {"ok": False, "error": str(exc)})
                return
            if path in ("/v1/events", "/api/plugin/events"):
                try:
                    snap = bridge.fetch_telemetry_snapshot()
                    events = [
                        {"device_id": str(did), "telemetry": item}
                        for did, item in (snap or {}).items()
                        if isinstance(item, dict)
                    ]
                    self._send_json(
                        HTTPStatus.OK,
                        {
                            "ok": True,
                            "configured": bool(getattr(bridge, "_creds", True)),
                            "events": events,
                            "snapshot": snap,
                        },
                    )
                except Exception as exc:
                    self._send_json(HTTPStatus.BAD_GATEWAY, {"ok": False, "error": str(exc)})
                return
            self._send_json(HTTPStatus.NOT_FOUND, {"ok": False, "error": f"unknown route: {path}"})

        def do_POST(self) -> None:
            if not self._check_loopback():
                return
            path = urllib.parse.urlparse(self.path).path
            try:
                body = self._read_json()
                if path in ("/v1/credentials", "/api/petkit/credentials", "/api/plugin/credentials"):
                    sec = body.get("secrets") if isinstance(body.get("secrets"), dict) else body
                    cfg = body.get("config") if isinstance(body.get("config"), dict) else body
                    bridge.configure_credentials(
                        username=str(sec.get("username") or body.get("username") or ""),
                        password=str(sec.get("password") or body.get("password") or ""),
                        region=str(cfg.get("region") or sec.get("region") or body.get("region") or "CN"),
                        timezone=str(cfg.get("timezone") or sec.get("timezone") or body.get("timezone") or "Asia/Shanghai"),
                    )
                    self._send_json(HTTPStatus.OK, {"ok": True})
                    return
                if path in ("/v1/bindings", "/api/petkit/bindings", "/api/plugin/bindings"):
                    raw_devs = body.get("devices") if "devices" in body else body.get("bindings", [])
                    new_map: dict[str, str] = {}
                    if isinstance(raw_devs, list):
                        for item in raw_devs:
                            if not isinstance(item, dict):
                                continue
                            did_key = str(item.get("device_id") or "").strip()
                            icfg = item.get("config") if isinstance(item.get("config"), dict) else {}
                            ext_key = str(
                                icfg.get("provider_device_id")
                                or icfg.get("petkit_device_id")
                                or item.get("provider_device_id")
                                or ""
                            ).strip()
                            if did_key and ext_key:
                                new_map[did_key] = ext_key
                    elif isinstance(raw_devs, dict):
                        for k, v in raw_devs.items():
                            did_key = str(k).strip()
                            if isinstance(v, dict):
                                vcfg = v.get("config") if isinstance(v.get("config"), dict) else {}
                                ext_key = str(vcfg.get("provider_device_id") or vcfg.get("petkit_device_id") or "").strip()
                            else:
                                ext_key = str(v or "").strip()
                            if did_key and ext_key:
                                new_map[did_key] = ext_key
                    with binding_lock:
                        binding_id_map.clear()
                        binding_id_map.update(new_map)
                    set_fn = getattr(bridge, "set_device_bindings", None)
                    if callable(set_fn):
                        set_fn(raw_devs)
                    bound_cnt = len(raw_devs) if isinstance(raw_devs, (list, dict)) else 0
                    self._send_json(HTTPStatus.OK, {"ok": True, "bound": bound_cnt})
                    return
                if path in ("/v1/discover", "/api/petkit/discover", "/api/plugin/discover"):
                    sec = body.get("secrets") if isinstance(body.get("secrets"), dict) else body
                    cfg = body.get("config") if isinstance(body.get("config"), dict) else body
                    res = bridge.discover_account(
                        username=str(sec.get("username") or body.get("username") or ""),
                        password=str(sec.get("password") or body.get("password") or ""),
                        region=str(cfg.get("region") or sec.get("region") or body.get("region") or "CN"),
                        timezone=str(cfg.get("timezone") or sec.get("timezone") or body.get("timezone") or "Asia/Shanghai"),
                    )
                    self._send_json(HTTPStatus.OK, res)
                    return
                if path in ("/v1/snapshot", "/api/petkit/fetch_media", "/api/plugin/fetch_media"):
                    if "url" not in body:
                        snap = bridge.fetch_telemetry_snapshot()
                        self._send_json(
                            HTTPStatus.OK,
                            {"ok": True, "configured": bool(getattr(bridge, "_creds", True)), "snapshot": snap},
                        )
                        return
                    raw_url = body.get("url")
                    raw_max = body.get("max_bytes")
                    if raw_max is None:
                        max_bytes = 5 * 1024 * 1024
                    elif isinstance(raw_max, int) and not isinstance(raw_max, bool) and raw_max > 0:
                        max_bytes = max(1024, min(int(raw_max), 10 * 1024 * 1024))
                    else:
                        self._send_json(HTTPStatus.NOT_FOUND, {"ok": False, "error": "unavailable"})
                        return
                    allow_local = bool(
                        getattr(bridge, "_allow_local_test", False)
                        or getattr(self.server, "_allow_local_test", False)
                    )
                    try:
                        if not isinstance(raw_url, str):
                            raw = None
                        elif allow_local:
                            try:
                                raw = bridge.fetch_media_bytes(raw_url, max_bytes=max_bytes, _allow_local_test=True)
                            except TypeError:
                                raw = bridge.fetch_media_bytes(raw_url, max_bytes=max_bytes)
                        else:
                            raw = bridge.fetch_media_bytes(raw_url, max_bytes=max_bytes)
                    except Exception:
                        raw = None
                    if not raw:
                        self._send_json(HTTPStatus.NOT_FOUND, {"ok": False, "error": "unavailable"})
                        return
                    self._send_json(HTTPStatus.OK, {"ok": True, "b64": base64.b64encode(raw).decode("ascii")})
                    return
                if path == "/v1/stream/acquire":
                    raw_did = str(body.get("device_id") or "").strip()
                    if not raw_did:
                        self._send_json(HTTPStatus.BAD_REQUEST, {"ok": False, "error": "missing device_id"})
                        return
                    did = _resolve_bound_id(raw_did)
                    offer_str = str(body.get("offer_sdp") or "")
                    def_sd = bool(body.get("default_sd", False))
                    try:
                        sid, ans = bridge.create_whep_answer(did, offer_str, default_sd=def_sd)
                    except TypeError:
                        sid, ans = bridge.create_whep_answer(did, offer_str)
                    self._send_json(HTTPStatus.OK, {"ok": True, "session_id": sid, "answer_sdp": ans})
                    return
                if path == "/v1/stream/release":
                    raw_did = str(body.get("device_id") or "").strip()
                    if raw_did:
                        did = _resolve_bound_id(raw_did)
                        sid_opt = str(body.get("session_id") or "").strip() or None
                        bridge.close_whep_session(did, sid_opt)
                    self._send_json(HTTPStatus.OK, {"ok": True})
                    return
                if path.startswith(("/api/petkit/whep/", "/api/plugin/whep/")):
                    prefix = "/api/petkit/whep/" if path.startswith("/api/petkit/whep/") else "/api/plugin/whep/"
                    raw_did = urllib.parse.unquote(path.removeprefix(prefix).strip("/"))
                    did = _resolve_bound_id(raw_did)
                    offer_str = str(body.get("offer_sdp") or "")
                    def_sd = bool(body.get("default_sd", False))
                    try:
                        sid, ans = bridge.create_whep_answer(did, offer_str, default_sd=def_sd)
                    except TypeError:
                        sid, ans = bridge.create_whep_answer(did, offer_str)
                    self._send_json(HTTPStatus.OK, {"ok": True, "session_id": sid, "answer_sdp": ans})
                    return
                if path in ("/v1/action", "/api/plugin/action", "/api/petkit/action"):
                    dev_obj = body.get("device") if isinstance(body.get("device"), dict) else {}
                    cfg_obj = (
                        body.get("config")
                        if isinstance(body.get("config"), dict)
                        else (dev_obj.get("config") if isinstance(dev_obj.get("config"), dict) else {})
                    )
                    raw_did = str(body.get("device_id") or dev_obj.get("device_id") or "").strip()
                    bound_did = _resolve_bound_id(raw_did) if raw_did else ""
                    did = str(
                        body.get("provider_device_id")
                        or cfg_obj.get("provider_device_id")
                        or cfg_obj.get("petkit_device_id")
                        or (bound_did if bound_did != raw_did else "")
                        or raw_did
                    ).strip()
                    if not did:
                        self._send_json(HTTPStatus.BAD_REQUEST, {"ok": False, "error": "missing device_id"})
                        return
                    act = str(body.get("action") or "")
                    params = body.get("params") if isinstance(body.get("params"), dict) else {}
                    res = bridge.execute_action(did, act, params)
                    self._send_json(HTTPStatus.OK, {"ok": True, "result": res})
                    return
                if path.startswith(("/api/petkit/action/", "/api/plugin/action/")):
                    prefix = "/api/petkit/action/" if path.startswith("/api/petkit/action/") else "/api/plugin/action/"
                    raw_did = urllib.parse.unquote(path.removeprefix(prefix).strip("/"))
                    did = _resolve_bound_id(raw_did)
                    act = str(body.get("action") or "")
                    params = body.get("params") if isinstance(body.get("params"), dict) else {}
                    res = bridge.execute_action(did, act, params)
                    self._send_json(HTTPStatus.OK, {"ok": True, "result": res})
                    return
                self._send_json(HTTPStatus.NOT_FOUND, {"ok": False, "error": f"unknown route: {path}"})
            except Exception as exc:
                self._send_json(HTTPStatus.BAD_GATEWAY, {"ok": False, "error": str(exc)})

        def do_DELETE(self) -> None:
            if not self._check_loopback():
                return
            path = urllib.parse.urlparse(self.path).path
            if path == "/v1/stream/release":
                body = self._read_json()
                raw_did = str(body.get("device_id") or "").strip()
                if raw_did:
                    did = _resolve_bound_id(raw_did)
                    sid_opt = str(body.get("session_id") or "").strip() or None
                    bridge.close_whep_session(did, sid_opt)
                self._send_json(HTTPStatus.OK, {"ok": True})
                return
            if path.startswith(("/api/petkit/whep/", "/api/plugin/whep/")):
                prefix = "/api/petkit/whep/" if path.startswith("/api/petkit/whep/") else "/api/plugin/whep/"
                parts = [urllib.parse.unquote(p) for p in path.removeprefix(prefix).split("/") if p]
                if parts:
                    did = _resolve_bound_id(parts[0])
                    bridge.close_whep_session(did, parts[1] if len(parts) > 1 else None)
                self._send_json(HTTPStatus.OK, {"ok": True})
                return
            self._send_json(HTTPStatus.NOT_FOUND, {"ok": False, "error": f"unknown route: {path}"})

    return _SidecarRequestHandler


def create_petkit_sidecar_http_server(
    host: str = "127.0.0.1",
    port: int = 18195,
    *,
    bridge: Any | None = None,
) -> ThreadingHTTPServer:
    if bridge is None:
        try:
            from .petkit_bridge import PetkitBridgeDriver
        except ImportError:
            import sys as _sys
            from pathlib import Path as _Path

            _here = str(_Path(__file__).resolve().parent)
            if _here not in _sys.path:
                _sys.path.insert(0, _here)
            from petkit_bridge import PetkitBridgeDriver  # type: ignore[no-redef]

        bridge = PetkitBridgeDriver()
    srv = _SidecarHTTPServer((host, port), make_petkit_sidecar_handler(bridge))
    srv._bridge = bridge  # type: ignore[attr-defined]
    return srv


def main() -> None:  # pragma: no cover
    parser = argparse.ArgumentParser(description="Standalone PetKit Sidecar Bridge for CatHub")
    parser.add_argument("--host", default=os.environ.get("PETKIT_SIDECAR_HOST", "127.0.0.1"))
    parser.add_argument("--port", type=int, default=int(os.environ.get("PETKIT_SIDECAR_PORT", "18195")))
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s [%(name)s] %(message)s")
    srv = create_petkit_sidecar_http_server(args.host, args.port)
    bridge = getattr(srv, "_bridge", None)
    env_u = os.environ.get("PETKIT_USERNAME", "").strip()
    env_p = os.environ.get("PETKIT_PASSWORD", "")
    if bridge is not None and env_u and env_p:
        bridge.configure_credentials(
            username=env_u,
            password=env_p,
            region=os.environ.get("PETKIT_REGION", "CN"),
            timezone=os.environ.get("TZ", "Asia/Shanghai"),
        )

    def _handle_sig(_signum: int, _frame: Any) -> None:
        threading.Thread(target=srv.shutdown, daemon=True).start()

    signal.signal(signal.SIGTERM, _handle_sig)
    signal.signal(signal.SIGINT, _handle_sig)
    LOGGER.info("cathub-sidecar-petkit listening on http://%s:%d", args.host, args.port)
    try:
        srv.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        if bridge is not None and hasattr(bridge, "shutdown"):
            try:
                bridge.shutdown()
            except Exception:
                pass
        srv.server_close()


if __name__ == "__main__":  # pragma: no cover
    main()
