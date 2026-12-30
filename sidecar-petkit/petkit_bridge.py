"""Tier-3 HA-Free PetKit (小佩全系) Bridge: account discovery, controls, generation-locked PTZ & Agora WHEP."""

from __future__ import annotations

import asyncio
import http.client
import ipaddress
import logging
import math
import socket
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from typing import Any

import aiohttp

try:
    from .agora.whep_proxy import StandaloneAgoraWhepManager
except ImportError:
    from agora.whep_proxy import StandaloneAgoraWhepManager  # type: ignore[no-redef]

LOGGER = logging.getLogger("cathub.drivers.petkit")


def _parse_int_param(mapping: dict[str, Any], key: str, default: int) -> int:
    if key not in mapping:
        return default
    raw = mapping[key]
    if raw is None or isinstance(raw, bool) or not isinstance(raw, (int, float, str)):
        raise ValueError(f"'{key}' must be an integer")
    if isinstance(raw, float):
        if not math.isfinite(raw) or not raw.is_integer():
            raise ValueError(f"'{key}' must be a finite integer")
        return int(raw)
    if isinstance(raw, str):
        raw = raw.strip()
        if not raw:
            raise ValueError(f"'{key}' must be an integer")
    try:
        return int(raw)
    except (ValueError, TypeError, OverflowError) as exc:
        raise ValueError(f"'{key}' must be an integer") from exc


def _is_http_url(value: Any) -> str:
    if not isinstance(value, str):
        return ""
    clean = value.strip()
    if not clean:
        return ""
    parsed = urllib.parse.urlparse(clean)
    if parsed.scheme.lower() not in ("http", "https") or not parsed.hostname:
        return ""
    return clean


_MEDIA_MAX_BYTES_FLOOR = 1024
_MEDIA_MAX_BYTES_CEIL = 10 * 1024 * 1024


def _is_globally_routable_ip(ip_raw: str) -> bool:
    try:
        ip = ipaddress.ip_address(str(ip_raw).split("%", 1)[0])
    except ValueError:
        return False
    candidates = [ip]
    if isinstance(ip, ipaddress.IPv6Address) and ip.ipv4_mapped is not None:
        candidates.append(ip.ipv4_mapped)
    for addr in candidates:
        if (
            addr.is_private
            or addr.is_loopback
            or addr.is_link_local
            or addr.is_multicast
            or addr.is_reserved
            or addr.is_unspecified
            or not addr.is_global
        ):
            return False
    return True


class _DenyRedirectHandler(urllib.request.HTTPRedirectHandler):
    def redirect_request(
        self,
        req: urllib.request.Request,
        fp: Any,
        code: int,
        msg: str,
        headers: Any,
        newurl: str,
    ) -> urllib.request.Request | None:
        raise urllib.error.HTTPError(req.full_url, 403, "Redirects forbidden", headers, None)


class _PinnedHTTPConnection(http.client.HTTPConnection):
    def __init__(self, host: str, *args: Any, pinned_ip: str = "", **kwargs: Any) -> None:
        self._pinned_ip = pinned_ip
        super().__init__(host, *args, **kwargs)

    def connect(self) -> None:
        target = self._pinned_ip or self.host
        self.sock = socket.create_connection((target, self.port), self.timeout)


class _PinnedHTTPSConnection(http.client.HTTPSConnection):
    def __init__(self, host: str, *args: Any, pinned_ip: str = "", orig_hostname: str = "", **kwargs: Any) -> None:
        self._pinned_ip = pinned_ip
        self._orig_hostname = orig_hostname
        super().__init__(host, *args, **kwargs)

    def connect(self) -> None:
        target = self._pinned_ip or self.host
        raw_sock = socket.create_connection((target, self.port), self.timeout)
        try:
            self.sock = self._context.wrap_socket(raw_sock, server_hostname=self._orig_hostname or self.host)
        except Exception:
            raw_sock.close()
            raise


class _PinnedHTTPHandler(urllib.request.HTTPHandler):
    def __init__(self, pinned_ip: str) -> None:
        super().__init__()
        self._pinned_ip = pinned_ip

    def http_open(self, req: urllib.request.Request) -> Any:
        return self.do_open(
            lambda host, **kw: _PinnedHTTPConnection(host, pinned_ip=self._pinned_ip, **kw),
            req,
        )


class _PinnedHTTPSHandler(urllib.request.HTTPSHandler):
    def __init__(self, pinned_ip: str, orig_hostname: str) -> None:
        super().__init__()
        self._pinned_ip = pinned_ip
        self._orig_hostname = orig_hostname

    def https_open(self, req: urllib.request.Request) -> Any:
        return self.do_open(
            lambda host, **kw: _PinnedHTTPSConnection(
                host,
                pinned_ip=self._pinned_ip,
                orig_hostname=self._orig_hostname,
                **kw,
            ),
            req,
            context=self._context,
        )


def _pick_http_url(*sources: Any, attrs: tuple[str, ...]) -> str:
    for src in sources:
        if src is None:
            continue
        for attr in attrs:
            candidate = _is_http_url(getattr(src, attr, None))
            if candidate:
                return candidate
    return ""


def _pick_optional_float(*sources: Any, attrs: tuple[str, ...]) -> float | None:
    for src in sources:
        if src is None:
            continue
        for attr in attrs:
            val = getattr(src, attr, None)
            if isinstance(val, (int, float)) and not isinstance(val, bool) and math.isfinite(float(val)):
                return float(val)
    return None


class PetkitBridgeDriver:
    """Standalone PetKit cloud/MQTT/WebRTC driver running on a dedicated background asyncio loop."""

    def __init__(self, *, allow_local_test: bool = False) -> None:
        self._loop = asyncio.new_event_loop()
        self._thread = threading.Thread(target=self._run_loop, name="cathub-petkit-loop", daemon=True)
        self._thread.start()
        self._http: aiohttp.ClientSession | None = None
        self._client: Any = None
        self._client_async_lock: asyncio.Lock | None = None
        self._creds: tuple[str, str, str, str] | None = None
        self._telem_lock = threading.Lock()
        self._telem_cache: tuple[float, dict[str, dict[str, Any]]] = (0.0, {})
        self._ptz_lock = threading.Lock()
        self._ptz_timer_lock = self._ptz_lock
        self._ptz_gen: dict[str, int] = {}
        self._ptz_timers: dict[str, threading.Timer] = {}
        self._standalone_rtm: dict[str, Any] = {}
        self._allow_local_test = bool(allow_local_test)
        self.whep = StandaloneAgoraWhepManager(self._async_get_client)

    def _run_loop(self) -> None:
        asyncio.set_event_loop(self._loop)
        self._loop.run_forever()

    def _run_coro(self, coro: Any, timeout: float = 25.0) -> Any:
        fut = asyncio.run_coroutine_threadsafe(coro, self._loop)
        return fut.result(timeout=timeout)

    def invalidate_telemetry_cache(self) -> None:
        with self._telem_lock:
            self._telem_cache = (0.0, {})

    def configure_credentials(self, *, username: str, password: str, region: str = "CN", timezone: str = "Asia/Shanghai") -> None:
        new_creds = (username.strip(), password, region.strip() or "CN", timezone.strip() or "Asia/Shanghai")
        if new_creds != self._creds:
            self._creds = new_creds
            self._client = None
            self.invalidate_telemetry_cache()

    async def _async_get_client(self, *, force_refresh: bool = False) -> Any:
        if self._client_async_lock is None:
            self._client_async_lock = asyncio.Lock()
        async with self._client_async_lock:
            if force_refresh:
                self._client = None
            if self._client is not None:
                return self._client
            if not self._creds or not (self._creds[0] and self._creds[1]):
                return None
            from pypetkitapi import PetKitClient

            if self._http is None or self._http.closed:
                self._http = aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=20))
            username, password, region, tz = self._creds
            cli = PetKitClient(username=username, password=password, region=region, timezone=tz, session=self._http)
            await cli.get_devices_data()
            self._client = cli
            return cli

    def discover_account(self, *, username: str, password: str, region: str = "CN", timezone: str = "Asia/Shanghai") -> dict[str, Any]:
        """Login to PetKit during onboarding and enumerate all devices + registered cats."""
        self.configure_credentials(username=username, password=password, region=region, timezone=timezone)

        async def _discover() -> dict[str, Any]:
            from pypetkitapi import FEEDER_WITH_CAMERA, FOUNTAIN_WITH_CAMERA, LITTER_WITH_CAMERA, Feeder, Litter, Pet, WaterFountain

            cli = await self._async_get_client()
            if cli is None:
                raise RuntimeError("小佩账号未配置")
            await cli.get_devices_data()
            devices_out: list[dict[str, Any]] = []
            cats_out: list[dict[str, Any]] = []
            cam_types = {t.lower() for t in (*FEEDER_WITH_CAMERA, *LITTER_WITH_CAMERA, *FOUNTAIN_WITH_CAMERA)}

            for eid, ent in (cli.petkit_entities or {}).items():
                if isinstance(ent, Pet):
                    cats_out.append(
                        {
                            "petkit_id": str(eid),
                            "name": str(getattr(ent, "name", "") or f"猫咪{eid}"),
                            "weight_mean": float(getattr(ent, "weight", 3.5) or 3.5),
                        }
                    )
                    continue
                nfo = getattr(ent, "device_nfo", None)
                dtype = str(getattr(nfo, "device_type", "") or "").lower()
                dname = str(getattr(nfo, "device_name", "") or dtype or eid)
                if isinstance(ent, Litter):
                    kind = "litter"
                elif isinstance(ent, Feeder):
                    kind = "feeder"
                elif isinstance(ent, WaterFountain):
                    kind = "fountain"
                else:
                    continue
                has_cam = dtype in cam_types
                devices_out.append(
                    {
                        "petkit_device_id": str(eid),
                        "device_type": dtype,
                        "kind": kind,
                        "name": dname,
                        "has_camera": has_cam,
                        "has_ptz": dtype in ("t6", "t5"),
                    }
                )
            return {"ok": True, "devices": devices_out, "cats": cats_out}

        return self._run_coro(_discover(), timeout=30.0)

    def fetch_telemetry_snapshot(self, *, min_interval_sec: float = 18.0) -> dict[str, dict[str, Any]]:
        """Poll structured states (weight, litter duration, online status, hopper/water alerts) from pypetkitapi."""
        if not self._creds:
            return {}
        now_mono = time.monotonic()
        with self._telem_lock:
            cached_ts, cached_snap = self._telem_cache
            if cached_snap and (now_mono - cached_ts) < max(0.0, float(min_interval_sec)):
                return {k: dict(v) for k, v in cached_snap.items()}

        async def _poll() -> dict[str, dict[str, Any]]:
            cli = await self._async_get_client()
            if cli is None:
                return {}
            try:
                await cli.get_devices_data()
            except Exception as exc:
                err_name = exc.__class__.__name__.lower()
                if "session" in err_name or "auth" in err_name or "401" in str(exc):
                    cli = await self._async_get_client(force_refresh=True)
                    if cli is None:
                        return {}
                    await cli.get_devices_data()
                else:
                    raise

            pet_names: dict[str, str] = {}
            pet_objs: list[Any] = []
            for eid, ent in (cli.petkit_entities or {}).items():
                if ent.__class__.__name__ == "Pet":
                    pet_names[str(eid)] = str(getattr(ent, "name", "") or "")
                    pet_objs.append(ent)

            def _norm_weight_kg(raw_w: Any) -> float | None:
                if raw_w is None or isinstance(raw_w, bool):
                    return None
                try:
                    w = float(raw_w)
                except (TypeError, ValueError):
                    return None
                if not math.isfinite(w) or w <= 0.0:
                    return None
                return round(w / 1000.0, 2) if w > 30.0 else round(w, 2)

            snap: dict[str, dict[str, Any]] = {}
            for eid, ent in (cli.petkit_entities or {}).items():
                if ent.__class__.__name__ == "Pet":
                    continue
                state = getattr(ent, "state", None)
                feed_state = getattr(state, "feed_state", None) if state else None
                dev_stats = getattr(ent, "device_stats", None)
                nfo = getattr(ent, "device_nfo", None)
                dname = str(getattr(nfo, "device_name", "") or "")

                pet_id = str(getattr(state, "pet_id", "") or getattr(ent, "last_pet_id", "") or "")
                last_used_by = pet_names.get(pet_id, pet_id)
                if not last_used_by:
                    graph_out = getattr(ent, "device_pet_graph_out", None)
                    if isinstance(graph_out, list) and graph_out:
                        last_used_by = str(getattr(graph_out[-1], "pet_name", "") or "")
                    elif dev_stats and getattr(dev_stats, "statistic_info", None):
                        sinfo = getattr(dev_stats, "statistic_info", [])
                        if isinstance(sinfo, list) and sinfo:
                            last_used_by = str(getattr(sinfo[-1], "pet_name", "") or "")

                weight_kg = _norm_weight_kg(getattr(ent, "last_pet_weight", None))
                dur_sec = getattr(ent, "last_use_duration", None)
                if (weight_kg is None or dur_sec is None) and pet_objs:
                    matched_pet = None
                    if last_used_by:
                        matched_pet = next((p for p in pet_objs if str(getattr(p, "name", "")) == last_used_by), None)
                    if matched_pet is None and dname:
                        matched_pet = next((p for p in pet_objs if str(getattr(p, "last_device_used", "")) == dname), None)
                    if matched_pet is None and ent.__class__.__name__ == "Litter" and len(pet_objs) == 1:
                        matched_pet = pet_objs[0]
                    if matched_pet is not None:
                        if weight_kg is None:
                            weight_kg = _norm_weight_kg(getattr(matched_pet, "last_measured_weight", None))
                        if dur_sec is None:
                            dur_sec = getattr(matched_pet, "last_duration_usage", None)
                        if not last_used_by:
                            last_used_by = str(getattr(matched_pet, "name", "") or "")

                times_used = getattr(ent, "times_used", None)
                if times_used is None:
                    times_used = getattr(ent, "in_times", None)
                if times_used is None and dev_stats is not None:
                    times_used = getattr(dev_stats, "times", None)

                times_eaten = getattr(state, "eat_count", None) if state else None
                if times_eaten is None and feed_state is not None:
                    ec = getattr(feed_state, "eat_count", None)
                    et = getattr(feed_state, "eat_times", None)
                    times_eaten = ec if ec is not None else (len(et) if isinstance(et, list) else None)

                avg_eat = getattr(state, "eat_avg", None) if state else None
                if avg_eat is None and feed_state is not None:
                    avg_eat = getattr(feed_state, "eat_avg", None)
                if avg_eat is None:
                    avg_eat = getattr(ent, "average_eating_time", None)

                grams_disp: int | None = None
                if feed_state is not None:
                    real_g = getattr(feed_state, "real_amount_total", None)
                    add_g = getattr(feed_state, "add_amount_total", None)
                    plan_real_g = getattr(feed_state, "plan_real_amount_total", None)
                    if any(
                        isinstance(v, (int, float)) and not isinstance(v, bool)
                        for v in (real_g, add_g, plan_real_g)
                    ):
                        rg = int(real_g) if isinstance(real_g, (int, float)) and not isinstance(real_g, bool) else 0
                        ag = int(add_g) if isinstance(add_g, (int, float)) and not isinstance(add_g, bool) else 0
                        pg = int(plan_real_g) if isinstance(plan_real_g, (int, float)) and not isinstance(plan_real_g, bool) else 0
                        grams_disp = max(rg, ag + pg)

                times_disp = getattr(state, "feed_count", None) if state else None
                if times_disp is None and feed_state is not None:
                    fs_times = getattr(feed_state, "times", None)
                    ft = getattr(feed_state, "feed_times", None)
                    ft_cnt = 0
                    if isinstance(ft, dict):
                        ft_cnt = sum(
                            1
                            for v in ft.values()
                            if isinstance(v, (int, float)) and not isinstance(v, bool) and v > 0
                        )
                    elif isinstance(ft, list):
                        ft_cnt = len(ft)
                    if isinstance(fs_times, int) and not isinstance(fs_times, bool) and fs_times > 0:
                        times_disp = max(fs_times, ft_cnt)
                    elif ft_cnt > 0:
                        times_disp = ft_cnt
                    elif grams_disp is not None:
                        times_disp = 0 if grams_disp <= 0 else max(1, int(round(grams_disp / 10.0)))

                food_low = False
                if state is not None:
                    f0 = getattr(state, "food", None)
                    f1 = getattr(state, "food1", None)
                    f2 = getattr(state, "food2", None)
                    food_low = bool(f0 == 0 or f1 == 0 or f2 == 0)

                light_st = getattr(state, "light_state", None) if state else None
                light_on = bool(
                    getattr(light_st, "work_process", 0)
                    if light_st is not None and hasattr(light_st, "work_process")
                    else light_st
                )
                feeding_active = bool(getattr(state, "feeding", False) or getattr(state, "eating", False)) if state else False

                snap[str(eid)] = {
                    "online": getattr(state, "pim", 1) != 0 if state else True,
                    "occupied": bool(getattr(state, "pet_in_time", 0)) if state else False,
                    "feeding_active": feeding_active,
                    "light": light_on,
                    "times_used": times_used,
                    "last_weight_kg": weight_kg,
                    "last_duration_sec": dur_sec,
                    "last_used_by": last_used_by,
                    "times_eaten": times_eaten,
                    "avg_eating_time": avg_eat,
                    "times_dispensed": times_disp,
                    "grams_dispensed": grams_disp,
                    "food_low": food_low,
                    "wastebin_full": bool(getattr(state, "box_full", False)) if state else False,
                    "water_lack": bool(getattr(ent, "lack_warning", False) or (getattr(state, "lack_warning", False) if state else False)),
                    "last_eat_event_url": _pick_http_url(
                        ent,
                        state,
                        nfo,
                        attrs=("last_eat_event_url", "last_eat_image", "eat_event_url", "eat_img"),
                    ),
                    "eat_event_ts": _pick_optional_float(
                        ent,
                        state,
                        attrs=("eat_event_ts", "last_eat_time", "pet_eat_time"),
                    ),
                    "dish_before_url": _pick_http_url(
                        ent,
                        state,
                        nfo,
                        attrs=("dish_before_url", "dish_before"),
                    ),
                    "dish_after_url": _pick_http_url(
                        ent,
                        state,
                        nfo,
                        attrs=("dish_after_url", "dish_after"),
                    ),
                }
            return snap

        try:
            fresh = self._run_coro(_poll(), timeout=20.0)
            if fresh:
                with self._telem_lock:
                    self._telem_cache = (time.monotonic(), {k: dict(v) for k, v in fresh.items()})
            return fresh
        except Exception as exc:
            LOGGER.debug("PetKit telemetry poll skipped: %s", exc)
            return {}

    def fetch_media_bytes(
        self,
        url: str,
        *,
        max_bytes: int = 5 * 1024 * 1024,
        _allow_local_test: bool = False,
    ) -> bytes | None:
        """Fetch transient PetKit media bytes via HTTP/HTTPS up to `max_bytes` without persisting the URL."""
        clean_url = _is_http_url(url)
        if not clean_url:
            return None
        if isinstance(max_bytes, bool) or not isinstance(max_bytes, int) or max_bytes <= 0:
            return None
        clamped_max = max(_MEDIA_MAX_BYTES_FLOOR, min(int(max_bytes), _MEDIA_MAX_BYTES_CEIL))
        parsed = urllib.parse.urlparse(clean_url)
        hostname = parsed.hostname
        if not hostname:
            return None
        port = parsed.port or (443 if parsed.scheme.lower() == "https" else 80)
        allow_local = bool(_allow_local_test or self._allow_local_test)
        verified_ip: str | None = None
        if not allow_local:
            try:
                infos = socket.getaddrinfo(hostname, port, type=socket.SOCK_STREAM)
            except OSError as exc:
                LOGGER.debug("PetKit media DNS resolution blocked: %s", exc)
                return None
            if not infos:
                return None
            for info in infos:
                sockaddr = info[4]
                if not sockaddr or not _is_globally_routable_ip(str(sockaddr[0])):
                    LOGGER.debug(
                        "PetKit media SSRF blocked non-global IP %s for %s",
                        sockaddr[0] if sockaddr else "?",
                        hostname,
                    )
                    return None
            verified_ip = str(infos[0][4][0]).split("%", 1)[0]
        req = urllib.request.Request(clean_url, method="GET")
        if verified_ip is not None:
            opener = urllib.request.build_opener(
                urllib.request.ProxyHandler({}),
                _PinnedHTTPHandler(verified_ip),
                _PinnedHTTPSHandler(verified_ip, hostname),
                _DenyRedirectHandler(),
            )
        else:
            opener = urllib.request.build_opener(urllib.request.ProxyHandler({}), _DenyRedirectHandler())
        try:
            with opener.open(req, timeout=10.0) as resp:
                raw = resp.read(clamped_max + 1)
                if not isinstance(raw, (bytes, bytearray)) or len(raw) > clamped_max:
                    return None
                return bytes(raw)
        except Exception as exc:
            LOGGER.debug("PetKit media fetch failed: %s", exc)
            return None

    def create_whep_answer(self, petkit_device_id: str, offer_sdp: str, *, default_sd: bool = False) -> tuple[str, str]:
        return self._run_coro(self.whep.create_session(str(petkit_device_id), offer_sdp, default_sd=default_sd), timeout=28.0)

    def close_whep_session(self, petkit_device_id: str, session_id: str | None = None) -> bool:
        closed = self._run_coro(
            self.whep.close_session(
                str(petkit_device_id),
                expected_session_id=session_id,
                penalize_edge=(session_id is None),
            ),
            timeout=10.0,
        )
        if session_id is None:
            try:
                self._run_coro(self.whep._reset_local_go2rtc_raw_stream(str(petkit_device_id), only_if_idle=False), timeout=3.0)
            except Exception:
                pass
        return closed

    def has_active_whep_session(self, petkit_device_id: str) -> bool:
        return self.whep.has_active_session(str(petkit_device_id))

    def execute_action(self, petkit_device_id: str, action: str, params: dict[str, Any]) -> dict[str, Any]:
        """Dispatch whitelisted PetKit commands (manual feed, call pet, clean/level/light litter, deterministic PTZ)."""
        if not isinstance(params, dict):
            raise ValueError("params must be an object")
        did = _parse_int_param({"petkit_device_id": petkit_device_id}, "petkit_device_id", 0)
        grams: int | None = None
        if action == "feeder_feed":
            grams = _parse_int_param(params, "grams", 10)
            if grams not in (1, 2, 3, 4, 5, 10, 20, 30, 40, 50):
                raise ValueError("出粮克数仅支持 10/20/30/40/50g")

        async def _send_cmd(cmd_name: str, payload: dict[str, Any] | None = None) -> dict[str, Any]:
            import pypetkitapi.command as pk_cmd

            DeviceCommand = getattr(pk_cmd, "DeviceCommand", None)
            FeederCommand = getattr(pk_cmd, "FeederCommand", None)
            LitterCommand = getattr(pk_cmd, "LitterCommand", None)
            DeviceAction = getattr(pk_cmd, "DeviceAction", None)
            LBCommand = getattr(pk_cmd, "LBCommand", None)

            async def _exec_once(cli: Any) -> Any:
                ent = (getattr(cli, "petkit_entities", None) or {}).get(did) or (getattr(cli, "petkit_entities", None) or {}).get(str(did))
                if ent is None and hasattr(cli, "get_devices_data"):
                    await cli.get_devices_data()
                    ent = (getattr(cli, "petkit_entities", None) or {}).get(did) or (getattr(cli, "petkit_entities", None) or {}).get(str(did))
                dtype = str(getattr(getattr(ent, "device_nfo", None), "device_type", "") or "").lower()

                if cmd_name == "manual_feed":
                    amt = grams if grams is not None else 10
                    feed_cmd = getattr(FeederCommand, "MANUAL_FEED", None) or getattr(DeviceCommand, "MANUAL_FEED", "manual_feed")
                    if dtype in ("d4s", "d4sh"):
                        factor1 = int(getattr(getattr(ent, "settings", None), "factor1", None) or 10) or 10
                        portions = amt if amt <= 5 else max(1, min(10, int(round(amt / float(factor1)))))
                        feed_body = {"amount1": portions, "amount2": 0}
                    else:
                        if amt < 10:
                            raise ValueError("出粮克数仅支持 10/20/30/40/50g")
                        feed_body = {"amount": amt}
                    return await cli.send_api_request(did, feed_cmd, feed_body)
                if cmd_name == "feeder_sound":
                    if dtype == "d3" and FeederCommand is not None and hasattr(FeederCommand, "CALL_PET"):
                        return await cli.send_api_request(did, FeederCommand.CALL_PET)
                    if FeederCommand is not None and hasattr(FeederCommand, "PLAY_SOUND"):
                        raw_snd = getattr(getattr(ent, "settings", None), "selected_sound", 0)
                        snd = raw_snd if isinstance(raw_snd, int) and raw_snd >= 0 else 0
                        return await cli.send_api_request(did, FeederCommand.PLAY_SOUND, snd)
                    call_cmd = getattr(FeederCommand, "CALL_PET", "call_pet")
                    return await cli.send_api_request(did, call_cmd)
                if cmd_name in ("clean_litter", "litter_scoop"):
                    if DeviceAction is not None and LBCommand is not None and hasattr(LBCommand, "CLEANING"):
                        return await cli.send_api_request(did, DeviceCommand.CONTROL_DEVICE, {DeviceAction.START: LBCommand.CLEANING})
                    return await cli.send_api_request(did, LitterCommand.START_MAINTENANCE, {"type": 0})
                if cmd_name in ("level_litter", "litter_level"):
                    if DeviceAction is not None and LBCommand is not None and hasattr(LBCommand, "LEVELING"):
                        return await cli.send_api_request(did, DeviceCommand.CONTROL_DEVICE, {DeviceAction.START: LBCommand.LEVELING})
                    return await cli.send_api_request(did, LitterCommand.START_MAINTENANCE, {"type": 2})
                if cmd_name == "litter_light":
                    enable_on = bool((payload or {}).get("enable", True))
                    if DeviceAction is not None and LBCommand is not None and hasattr(LBCommand, "LIGHT"):
                        act_k = DeviceAction.START if enable_on else DeviceAction.END
                        return await cli.send_api_request(did, DeviceCommand.CONTROL_DEVICE, {act_k: LBCommand.LIGHT})
                    return await cli.send_api_request(did, DeviceCommand.CONTROL_DEVICE, {"light": 1 if enable_on else 0})
                if cmd_name == "ptz":
                    return await cli.send_api_request(did, DeviceCommand.CONTROL_DEVICE, payload or {})
                return True

            cli = await self._async_get_client()
            if cli is None:
                raise RuntimeError("小佩客户端未就绪")
            try:
                ok = await _exec_once(cli)
            except Exception as exc:
                # The vendor may already have dispensed before a session error arrived.
                if cmd_name == "manual_feed":
                    raise
                err_name = exc.__class__.__name__.lower()
                err_msg = str(exc).lower()
                if "session" in err_name or "auth" in err_name or "session" in err_msg or "401" in err_msg:
                    cli = await self._async_get_client(force_refresh=True)
                    if cli is None:
                        raise RuntimeError("小佩重新登录失败") from exc
                    ok = await _exec_once(cli)
                else:
                    raise
            if ok is False or (isinstance(ok, dict) and ok.get("ok") is False):
                raise RuntimeError(f"小佩设备拒绝或不支持该指令 ({cmd_name})")
            return {"ok": True}

        if action == "feeder_feed":
            out = self._run_coro(_send_cmd("manual_feed"), timeout=15.0)
            self.invalidate_telemetry_cache()
            return out
        if action == "feeder_sound":
            return self._run_coro(_send_cmd("feeder_sound"), timeout=15.0)
        if action in ("clean_litter", "litter_scoop", "level_litter", "litter_level"):
            out = self._run_coro(_send_cmd(action), timeout=15.0)
            self.invalidate_telemetry_cache()
            return out
        if action == "litter_light":
            enable_val = bool(params.get("enable", True))
            out = self._run_coro(_send_cmd("litter_light", {"enable": enable_val}), timeout=15.0)
            self.invalidate_telemetry_cache()
            if not isinstance(out, dict) or out.get("ok") is not True:
                return {"ok": False}
            return {**out, "light_on": enable_val}
        if action in ("set_quality", "petkit_quality"):
            raw_qual = params.get("quality", "hd")
            if not isinstance(raw_qual, str):
                raise ValueError("'quality' must be a string")
            qual = raw_qual.strip().lower()
            return self._run_coro(self.whep.set_quality(str(petkit_device_id), qual == "sd"), timeout=10.0)
        if action == "litter_ptz":
            raw_mode = params.get("mode", "outward")
            if raw_mode is not None and not isinstance(raw_mode, str):
                raise ValueError("'mode' must be a string")
            mode = str(raw_mode or "outward").strip().lower()

            timer_sec = 0.0
            slow_step_iv = 0.0
            if mode == "outward":
                ptz_type, ptz_dir, timer_sec = 1, -1, 7.5
            elif mode == "inward":
                ptz_type, ptz_dir, timer_sec = 1, 1, 7.5
            elif mode == "nudge_left":
                raw_dur = params.get("duration_sec")
                if raw_dur is None:
                    ptz_type, ptz_dir = 0, -1
                else:
                    if isinstance(raw_dur, bool):
                        raise ValueError("'duration_sec' must be a number")
                    dur_val = float(raw_dur)
                    if not math.isfinite(dur_val):
                        dur_val = 0.25
                    ptz_type, ptz_dir, timer_sec = 1, -1, max(0.15, min(3.0, dur_val))
            elif mode == "nudge_right":
                raw_dur = params.get("duration_sec")
                if raw_dur is None:
                    ptz_type, ptz_dir = 0, 1
                else:
                    if isinstance(raw_dur, bool):
                        raise ValueError("'duration_sec' must be a number")
                    dur_val = float(raw_dur)
                    if not math.isfinite(dur_val):
                        dur_val = 0.25
                    ptz_type, ptz_dir, timer_sec = 1, 1, max(0.15, min(3.0, dur_val))
            elif mode in ("left", "step_left"):
                ptz_type, ptz_dir = 0, -1
            elif mode in ("right", "step_right"):
                ptz_type, ptz_dir = 0, 1
            elif mode == "step":
                ptz_type, ptz_dir = 0, _parse_int_param(params, "dir", 0)
            elif mode == "start":
                d = -1 if _parse_int_param(params, "dir", -1) < 0 else 1
                if bool(params.get("slow")):
                    ptz_type, ptz_dir, slow_step_iv = 0, d, 0.42
                else:
                    ptz_type, ptz_dir, timer_sec = 1, d, 8.0
            elif mode == "stop":
                ptz_type, ptz_dir = 1, 0
            elif mode == "flip":
                ptz_type, ptz_dir = 2, 0
            elif mode == "warm":
                did_key = str(did)
                async def _warm_rtm() -> dict[str, Any]:
                    sess = self.whep._sessions.get(did_key)
                    if sess is not None and getattr(sess, "agora_rtm", None) is not None:
                        try:
                            await sess.agora_rtm._ensure_session()
                        except Exception:
                            pass
                        return {"ok": True, "warm": "active_session"}
                    if self._creds:
                        await self._async_get_client()
                    return {"ok": True, "warm": "client_ready"}
                return self._run_coro(_warm_rtm(), timeout=4.0)
            else:
                raise ValueError(f"Unsupported litter_ptz mode: {mode}")

            did_key = str(did)
            with self._ptz_timer_lock:
                my_gen = self._ptz_gen.get(did_key, 0) + 1
                self._ptz_gen[did_key] = my_gen
                old_t = self._ptz_timers.pop(did_key, None)
                if old_t:
                    old_t.cancel()

            async def _revive_or_start_standalone_rtm(target_rtm: Any | None = None) -> Any | None:
                try:
                    from .agora.agora_rtm import AgoraRTMSignaling
                    from .agora.const import AGORA_APP_ID
                    from .agora.webrtc_common import fetch_petkit_live_feed
                except ImportError:
                    from agora.agora_rtm import AgoraRTMSignaling  # type: ignore[no-redef]
                    from agora.const import AGORA_APP_ID  # type: ignore[no-redef]
                    from agora.webrtc_common import fetch_petkit_live_feed  # type: ignore[no-redef]

                cli = await self._async_get_client()
                if cli is None:
                    return None
                is_sd_val = self.whep.get_is_sd(did_key)
                try:
                    lf = await fetch_petkit_live_feed(cli, did_key, definition=1 if is_sd_val else 2)
                except Exception as exc:
                    err_s = f"{exc.__class__.__name__}:{exc}".lower()
                    if "session" in err_s or "auth" in err_s or "401" in err_s:
                        cli = await self._async_get_client(force_refresh=True)
                        lf = await fetch_petkit_live_feed(cli, did_key, definition=1 if is_sd_val else 2) if cli else None
                    else:
                        return None
                if lf is None:
                    return None
                rtm = target_rtm or self._standalone_rtm.get(did_key)
                if rtm is None:
                    rtm = AgoraRTMSignaling(AGORA_APP_ID, is_sd=is_sd_val)
                    self._standalone_rtm[did_key] = rtm
                if await rtm.start_live(lf):
                    return rtm
                return None

            async def _send_ptz_with_wake(p_type: int, p_dir: int, *, allow_wake: bool = False) -> dict[str, Any]:
                sess = self.whep._sessions.get(did_key)
                if sess is not None and getattr(sess, "agora_rtm", None) is not None:
                    rtm_task = getattr(sess, "rtm_start_task", None)
                    if rtm_task is not None and not rtm_task.done() and p_dir != 0:
                        try:
                            await asyncio.wait_for(asyncio.shield(rtm_task), timeout=4.5)
                        except Exception:
                            pass
                    try:
                        sent = await sess.agora_rtm.send_ptz_ctrl(p_type, p_dir)
                        if sent:
                            return {"ok": True, "via": "agora_rtm"}
                    except Exception:
                        pass
                    if p_dir != 0 and self._creds:
                        try:
                            revived = await _revive_or_start_standalone_rtm(sess.agora_rtm)
                            if revived is not None and await revived.send_ptz_ctrl(p_type, p_dir):
                                return {"ok": True, "via": "agora_rtm"}
                        except Exception:
                            pass

                stand_rtm = self._standalone_rtm.get(did_key)
                if stand_rtm is not None:
                    try:
                        if await stand_rtm.send_ptz_ctrl(p_type, p_dir):
                            return {"ok": True, "via": "agora_rtm"}
                    except Exception:
                        pass

                if allow_wake and p_dir != 0 and bool(params.get("wake_retry")):
                    raw_max = params.get("wake_max_retries", 2)
                    max_retries = max(1, min(10, int(2 if raw_max is None else raw_max)))
                    raw_iv = params.get("wake_retry_interval_sec", 0.55)
                    iv_val = float(0.55 if raw_iv is None else raw_iv)
                    retry_iv = max(0.05, min(2.5, iv_val if math.isfinite(iv_val) else 0.55))
                    for _ in range(max_retries):
                        await asyncio.sleep(retry_iv)
                        with self._ptz_timer_lock:
                            if self._ptz_gen.get(did_key) != my_gen:
                                return {"ok": True, "superseded": True, "via": "agora_rtm"}
                        sess = self.whep._sessions.get(did_key)
                        if sess is not None and getattr(sess, "agora_rtm", None) is not None:
                            rtm_task = getattr(sess, "rtm_start_task", None)
                            if rtm_task is not None and not rtm_task.done():
                                try:
                                    await asyncio.wait_for(asyncio.shield(rtm_task), timeout=3.5)
                                except Exception:
                                    pass
                            try:
                                if await sess.agora_rtm.send_ptz_ctrl(p_type, p_dir):
                                    return {"ok": True, "via": "agora_rtm"}
                            except Exception:
                                pass
                    if self._creds:
                        try:
                            revived_stand = await _revive_or_start_standalone_rtm()
                            if revived_stand is not None and await revived_stand.send_ptz_ctrl(p_type, p_dir):
                                return {"ok": True, "via": "agora_rtm"}
                        except Exception:
                            pass
                        raise RuntimeError("请先切到猫厕所画面唤醒视频流后再转云台")

                if p_dir != 0 and sess is None and self._creds:
                    try:
                        revived_stand = await _revive_or_start_standalone_rtm()
                        if revived_stand is not None and await revived_stand.send_ptz_ctrl(p_type, p_dir):
                            return {"ok": True, "via": "agora_rtm"}
                    except Exception:
                        pass

                if p_dir == 0 and sess is None and self._creds:
                    return {"ok": True, "stopped_idle": True}
                return await _send_cmd("ptz", {"ptz_type": p_type, "ptz_dir": p_dir})

            res = self._run_coro(_send_ptz_with_wake(ptz_type, ptz_dir, allow_wake=True), timeout=14.0)

            if slow_step_iv > 0.0 and not (isinstance(res, dict) and res.get("superseded")):
                def _schedule_slow_step(remaining: int = 18, expected_gen: int = my_gen) -> None:
                    if remaining <= 0:
                        return
                    with self._ptz_timer_lock:
                        if self._ptz_gen.get(did_key) != expected_gen:
                            return
                        prev_st = self._ptz_timers.pop(did_key, None)
                        if prev_st:
                            prev_st.cancel()

                        def _step_tick() -> None:
                            with self._ptz_timer_lock:
                                if self._ptz_gen.get(did_key) != expected_gen:
                                    return
                                self._ptz_timers.pop(did_key, None)
                            try:
                                self._run_coro(_send_ptz_with_wake(0, ptz_dir, allow_wake=False), timeout=6.0)
                            except Exception:
                                pass
                            _schedule_slow_step(remaining - 1, expected_gen)

                        st = threading.Timer(slow_step_iv, _step_tick)
                        st.daemon = True
                        self._ptz_timers[did_key] = st
                        st.start()

                _schedule_slow_step()
            elif timer_sec > 0.0 and not (isinstance(res, dict) and res.get("superseded")):
                def _auto_stop(expected_gen: int = my_gen) -> None:
                    with self._ptz_timer_lock:
                        if self._ptz_gen.get(did_key) != expected_gen:
                            return
                        self._ptz_timers.pop(did_key, None)
                    try:
                        self._run_coro(_send_ptz_with_wake(1, 0, allow_wake=False), timeout=8.0)
                    except Exception:
                        pass

                with self._ptz_timer_lock:
                    if self._ptz_gen.get(did_key) == my_gen:
                        prev_t = self._ptz_timers.pop(did_key, None)
                        if prev_t:
                            prev_t.cancel()
                        t = threading.Timer(timer_sec, _auto_stop)
                        t.daemon = True
                        self._ptz_timers[did_key] = t
                        t.start()
            return {**(res if isinstance(res, dict) else {}), "ok": True, "mode": mode, "generation": my_gen}

        raise ValueError(f"Unsupported PetKit action: {action}")

    def shutdown(self) -> None:
        with self._ptz_timer_lock:
            for k in list(self._ptz_gen.keys()):
                self._ptz_gen[k] += 1
            for t in self._ptz_timers.values():
                t.cancel()
            self._ptz_timers.clear()
        try:
            async def _close_all() -> None:
                for rtm in list(self._standalone_rtm.values()):
                    try:
                        await rtm.stop_live(send_stop=True)
                    except Exception:
                        pass
                self._standalone_rtm.clear()
                await self.whep.shutdown()

            self._run_coro(_close_all(), timeout=8.0)
        except Exception:
            pass
        self._loop.call_soon_threadsafe(self._loop.stop)
