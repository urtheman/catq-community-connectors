"""HA-free WHEP upstream session manager bridging PetKit Agora WebRTC directly into go2rtc."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
import json
import os
from pathlib import Path
import secrets
import time
from typing import Any

import aiohttp

from .agora_api import RESPONSE_FLAGS, SERVICE_IDS, AgoraAPIClient, AgoraResponse
from .agora_rtm import AgoraRTMSignaling
from .agora_websocket import AgoraWebSocketHandler
from .const import AGORA_APP_ID, LOGGER
from .webrtc_common import fetch_petkit_live_feed

TOKEN_REFRESH_INTERVAL_SECONDS = 20 * 60


@dataclass
class SimpleIceCandidate:
    """Minimal RTCIceCandidateInit replacement without Home Assistant dependency."""

    candidate: str
    sdp_mid: str | None = "0"
    sdp_m_line_index: int | None = 0


@dataclass
class AgoraUpstreamSession:
    """Active Agora WebRTC upstream session feeding local go2rtc."""

    session_id: str
    device_id: str
    agora_handler: AgoraWebSocketHandler
    agora_rtm: AgoraRTMSignaling
    app_id: str = AGORA_APP_ID
    channel_id: str = ""
    rtc_token: str = ""
    uid: int = 0
    gateway_ip: str = ""
    started_mono: float = 0.0
    rtm_start_task: asyncio.Task[bool] | None = None
    refresh_task: asyncio.Task[None] | None = None


@dataclass
class _WakingRtmState:
    """In-flight RTM wake state preserved across go2rtc's 5s HTTP WHEP retries."""

    device_id: str
    is_sd_val: int
    live_feed: Any
    agora_rtm: AgoraRTMSignaling
    rtm_start_task: asyncio.Task[bool]
    agora_resp: AgoraResponse
    started_mono: float


class StandaloneAgoraWhepManager:
    """Manages per-device single-flight Agora WebRTC sessions without Home Assistant."""

    # TRAP-06 verified ISP/telecom UDP-blackhole /24 subnets that pass WSS TCP join_v3
    # yet drop 100% of WebRTC STUN/SRTP UDP packets. Kept strictly at lowest fallback tier.
    KNOWN_DEAD_AGORA_PREFIXES24: frozenset[str] = frozenset({
        "61.164.249.",
        "61.130.29.",
        "221.228.61.",
    })

    def __init__(self, petkit_client_getter: Any) -> None:
        self._get_client = petkit_client_getter
        self._lock = asyncio.Lock()
        self._device_locks: dict[str, asyncio.Lock] = {}
        self._sessions: dict[str, AgoraUpstreamSession] = {}
        self._waking_rtm: dict[str, _WakingRtmState] = {}
        self._device_is_sd: dict[str, int] = {}
        self._penalized_edge_prefixes: dict[str, float] = {}
        self._penalty_wall_exp: dict[str, float] = {}
        self._edge_strike_counts: dict[str, int] = {}
        self._edge_rr_seq: int = 0
        self._http_session: aiohttp.ClientSession | None = None
        self._load_persisted_penalties()

    @staticmethod
    def _penalty_store_path() -> Path | None:
        raw_dir = os.environ.get("CATHUB_DATA_DIR", "/data").strip()
        if not raw_dir:
            return None
        p = Path(raw_dir)
        if not p.is_dir() or not os.access(p, os.W_OK):
            return None
        return p / "agora_edge_penalties.json"

    def _load_persisted_penalties(self) -> None:
        sp = self._penalty_store_path()
        if sp is None or not sp.is_file():
            return
        try:
            raw = json.loads(sp.read_text(encoding="utf-8"))
            if not isinstance(raw, dict):
                return
            now_w = time.time()
            try:
                now_m = asyncio.get_running_loop().time()
            except RuntimeError:
                now_m = time.monotonic()
            cleaned_dirty = False
            for pref, exp_w in raw.items():
                rem = float(exp_w) - now_w
                if rem > 0 and isinstance(pref, str) and pref.endswith("."):
                    if pref in self.KNOWN_DEAD_AGORA_PREFIXES24:
                        self._edge_strike_counts[pref] = 99
                    elif rem > 3600.0:
                        # Auto-heal legacy 24h blanket bans on healthy transient subnets (e.g. 115.236.*).
                        cleaned_dirty = True
                        continue
                    else:
                        self._edge_strike_counts[pref] = 1
                    self._penalty_wall_exp[pref] = float(exp_w)
                    self._penalized_edge_prefixes[pref] = now_m + rem
            if cleaned_dirty:
                self._save_persisted_penalties()
        except Exception:
            pass

    def _save_persisted_penalties(self) -> None:
        sp = self._penalty_store_path()
        if sp is None:
            return
        try:
            now_w = time.time()
            active = {k: v for k, v in self._penalty_wall_exp.items() if v > now_w}
            self._penalty_wall_exp = active
            tmp = sp.with_name(f"{sp.name}.{os.getpid()}.part")
            tmp.write_text(json.dumps(active), encoding="utf-8")
            os.replace(tmp, sp)
        except Exception:
            pass

    @staticmethod
    def _ip_prefix24(ip: str) -> str:
        parts = str(ip or "").strip().split(".")
        return (".".join(parts[:3]) + ".") if len(parts) == 4 else ""

    def _penalize_edge_ip(self, ip: str, ttl_sec: float | None = None) -> None:
        pref = self._ip_prefix24(ip)
        if not pref:
            return
        try:
            now_m = asyncio.get_running_loop().time()
        except RuntimeError:
            now_m = time.monotonic()
        if pref in self.KNOWN_DEAD_AGORA_PREFIXES24:
            strikes = 99
            eff_ttl = float(ttl_sec) if ttl_sec is not None else 86400.0
        else:
            strikes = min(10, self._edge_strike_counts.get(pref, 0) + 1)
            graduated = 180.0 if strikes == 1 else (600.0 if strikes == 2 else 1800.0)
            eff_ttl = min(float(ttl_sec), 3600.0) if ttl_sec is not None else graduated
        self._edge_strike_counts[pref] = strikes
        self._penalized_edge_prefixes[pref] = now_m + eff_ttl
        self._penalty_wall_exp[pref] = time.time() + eff_ttl
        self._save_persisted_penalties()
        LOGGER.warning("Penalized UDP-stalled Agora edge subnet %s* (strikes=%d) for %.0fs", pref, strikes, eff_ttl)

    def _reorder_agora_edges(self, resp: AgoraResponse, now_m: float) -> bool:
        for pref, exp in list(self._penalized_edge_prefixes.items()):
            if now_m >= exp:
                self._penalized_edge_prefixes.pop(pref, None)
        gw_list = list(resp.get_gateway_addresses() or resp.addresses or [])
        if not gw_list:
            return False
        self._edge_rr_seq = (self._edge_rr_seq + 1) % 1024
        if len(gw_list) > 1:
            rot = self._edge_rr_seq % len(gw_list)
            gw_list = gw_list[rot:] + gw_list[:rot]
        healthy = [
            a for a in gw_list
            if self._ip_prefix24(a.ip) not in self._penalized_edge_prefixes
            and self._ip_prefix24(a.ip) not in self.KNOWN_DEAD_AGORA_PREFIXES24
        ]
        transient_penalized = sorted(
            [
                a for a in gw_list
                if self._ip_prefix24(a.ip) in self._penalized_edge_prefixes
                and self._ip_prefix24(a.ip) not in self.KNOWN_DEAD_AGORA_PREFIXES24
            ],
            key=lambda a: (
                self._edge_strike_counts.get(self._ip_prefix24(a.ip), 1),
                self._penalized_edge_prefixes.get(self._ip_prefix24(a.ip), 0.0),
            ),
        )
        dead_blackholes = [
            a for a in gw_list
            if self._ip_prefix24(a.ip) in self.KNOWN_DEAD_AGORA_PREFIXES24
        ]
        ordered = healthy + transient_penalized + dead_blackholes
        resp.addresses = ordered
        if resp.responses and RESPONSE_FLAGS["CHOOSE_SERVER"] in resp.responses:
            resp.responses[RESPONSE_FLAGS["CHOOSE_SERVER"]]["addresses"] = ordered
        return len(healthy) > 0

    def _get_device_lock(self, device_id: str) -> asyncio.Lock:
        return self._device_locks.setdefault(str(device_id), asyncio.Lock())

    async def _ensure_http(self) -> aiohttp.ClientSession:
        if self._http_session is None or self._http_session.closed:
            self._http_session = aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=20))
        return self._http_session

    def get_is_sd(self, device_id: str, default_sd: bool = True) -> int:
        return self._device_is_sd.get(str(device_id), 1 if default_sd else 0)

    def get_qualities(self) -> dict[str, str]:
        return {did: ("sd" if val else "hd") for did, val in self._device_is_sd.items()}

    def active_device_ids(self) -> list[str]:
        return list(self._sessions.keys())

    def has_active_session(self, device_id: str) -> bool:
        return str(device_id) in self._sessions

    def get_active_session_info(self, device_id: str) -> dict[str, Any]:
        sess = self._sessions.get(str(device_id))
        if sess is None:
            return {"active": False, "device_id": str(device_id)}
        return {
            "active": True,
            "device_id": str(device_id),
            "app_id": sess.app_id,
            "channel_id": sess.channel_id,
            "rtc_token": sess.rtc_token,
            "uid": sess.uid,
        }

    async def set_quality(self, device_id: str, is_sd: bool) -> dict[str, Any]:
        did = str(device_id)
        target = 1 if is_sd else 0
        prev = self._device_is_sd.get(did)
        self._device_is_sd[did] = target
        changed = prev is None or prev != target
        if changed:
            await self.close_session(did)
            await self._close_waking_rtm(did)
            await self._reset_local_go2rtc_raw_stream(did)
        return {"ok": True, "device_id": did, "quality": "sd" if target else "hd", "changed": changed}

    async def _close_waking_rtm(self, device_id: str) -> None:
        async with self._lock:
            waking = self._waking_rtm.pop(str(device_id), None)
        if waking is None:
            return
        if not waking.rtm_start_task.done():
            waking.rtm_start_task.cancel()
        await asyncio.gather(
            waking.rtm_start_task,
            waking.agora_rtm.stop_live(send_stop=True),
            return_exceptions=True,
        )

    async def _reset_local_go2rtc_raw_stream(self, device_id: str, *, only_if_idle: bool = False) -> None:
        """Reset dead Pion WebRTC producer in local go2rtc via PUT /api/streams?dst=... (kills active UDP producer without modifying go2rtc.yaml)."""
        http = await self._ensure_http()
        needle = f"/petkit/whep/{device_id}"
        try:
            async with http.get("http://127.0.0.1:1984/api/streams", timeout=aiohttp.ClientTimeout(total=1.5)) as resp:
                if resp.status != 200:
                    return
                streams = await resp.json()
        except Exception:
            return
        if not isinstance(streams, dict):
            return
        for stream_name, info in streams.items():
            if not isinstance(info, dict) or str(stream_name).startswith("webrtc:"):
                continue
            if only_if_idle and info.get("consumers"):
                continue
            producers = info.get("producers") or []
            matched_url = ""
            for prod in producers:
                if isinstance(prod, dict) and needle in str(prod.get("url") or ""):
                    matched_url = str(prod.get("url") or "")
                    break
            if not matched_url:
                continue
            src = matched_url if matched_url.startswith("webrtc:") else f"webrtc:{matched_url}"
            try:
                async with http.patch(
                    "http://127.0.0.1:1984/api/streams",
                    params={"name": str(stream_name), "src": src},
                    timeout=aiohttp.ClientTimeout(total=2.0),
                ) as p_resp:
                    LOGGER.info("Reset go2rtc stream %s for PetKit %s -> HTTP %s", stream_name, device_id, p_resp.status)
            except Exception:
                pass
            # Also reset any single-source relay stream pointing at rtsp://127.0.0.1:8554/{stream_name}?video
            relay_needle = f"/{stream_name}?"
            for dep_name, dep_info in streams.items():
                if not isinstance(dep_info, dict) or dep_name == stream_name or str(dep_name).startswith("webrtc:"):
                    continue
                dep_prods = dep_info.get("producers") or []
                if len(dep_prods) == 1 and isinstance(dep_prods[0], dict) and relay_needle in str(dep_prods[0].get("url") or ""):
                    dep_src = str(dep_prods[0].get("url") or "")
                    try:
                        async with http.patch(
                            "http://127.0.0.1:1984/api/streams",
                            params={"name": str(dep_name), "src": dep_src},
                            timeout=aiohttp.ClientTimeout(total=2.0),
                        ):
                            pass
                    except Exception:
                        pass

    async def _get_go2rtc_stream_stats(self, device_id: str) -> tuple[bool, int]:
        """Return `(has_active_consumer, bytes_recv)` for this PetKit stream in local go2rtc."""
        http = await self._ensure_http()
        needle = f"/petkit/whep/{device_id}"
        try:
            async with http.get("http://127.0.0.1:1984/api/streams", timeout=aiohttp.ClientTimeout(total=1.5)) as resp:
                if resp.status != 200:
                    return False, 0
                streams = await resp.json()
        except Exception:
            return False, 0
        if not isinstance(streams, dict):
            return False, 0
        has_cons = False
        max_rx = 0
        matched_names: set[str] = set()
        for stream_name, info in streams.items():
            if not isinstance(info, dict) or str(stream_name).startswith("webrtc:"):
                continue
            producers = info.get("producers") or []
            for p in producers:
                if isinstance(p, dict) and needle in str(p.get("url") or ""):
                    matched_names.add(str(stream_name))
                    if info.get("consumers"):
                        has_cons = True
                    rx = int(p.get("bytes_recv") or 0)
                    for r in (p.get("receivers") or []):
                        if isinstance(r, dict):
                            rx = max(rx, int(r.get("bytes") or 0))
                    max_rx = max(max_rx, rx)
        if matched_names and not has_cons:
            for stream_name, info in streams.items():
                if not isinstance(info, dict) or stream_name in matched_names or str(stream_name).startswith("webrtc:"):
                    continue
                if not info.get("consumers"):
                    continue
                for p in (info.get("producers") or []):
                    if isinstance(p, dict) and any(f"/{mn}?" in str(p.get("url") or "") for mn in matched_names):
                        has_cons = True
                        break
        return has_cons, max_rx

    async def _has_active_go2rtc_consumer(self, device_id: str) -> bool:
        """Return True if local go2rtc currently has >=1 active consumer on this PetKit stream."""
        has_cons, _ = await self._get_go2rtc_stream_stats(device_id)
        return has_cons

    async def _handle_upstream_connection_lost(self, device_id: str, *, expected_session_id: str) -> None:
        loop = asyncio.get_running_loop()
        sess = self._sessions.get(str(device_id))
        if sess is not None and sess.session_id == expected_session_id and sess.gateway_ip:
            # Penalize edge subnet when UDP/STUN failed (<32s, covering Agora's 22s channel stun timeout)
            # while go2rtc STILL had an active viewer/warmer; never penalize normal viewer close timeouts.
            if (loop.time() - sess.started_mono) < 32.0 and await self._has_active_go2rtc_consumer(device_id):
                self._penalize_edge_ip(sess.gateway_ip)
        closed = await self.close_session(device_id, expected_session_id=expected_session_id)
        if closed:
            await self._reset_local_go2rtc_raw_stream(device_id)

    async def _refresh_tokens_loop(self, sess: AgoraUpstreamSession, is_sd_val: int) -> None:
        """Fast-failover 5s UDP blackholes, reap idle sessions cleanly, and refresh RTM tokens every 20 minutes."""
        loop = asyncio.get_running_loop()
        _, baseline_rx = await self._get_go2rtc_stream_stats(sess.device_id)
        # Fast 7.0s zero-video-byte probe: don't wait 31-52s for Agora server STUN timeout on dead ISP edge subnets
        await asyncio.sleep(7.0)
        rtm_failed_early = (
            sess.rtm_start_task is not None
            and sess.rtm_start_task.done()
            and (
                sess.rtm_start_task.cancelled()
                or sess.rtm_start_task.exception() is not None
                or sess.rtm_start_task.result() is False
            )
        )
        if sess.gateway_ip and not rtm_failed_early:
            has_cons_early, bytes_rx_early = await self._get_go2rtc_stream_stats(sess.device_id)
            delta_rx = bytes_rx_early - baseline_rx if bytes_rx_early >= baseline_rx else bytes_rx_early
            if has_cons_early and delta_rx < 1024:
                LOGGER.warning(
                    "Fast-failover PetKit %s: 0 new UDP video bytes (delta=%dB, total=%dB) after 7s on %s",
                    sess.device_id,
                    delta_rx,
                    bytes_rx_early,
                    sess.gateway_ip,
                )
                self._penalize_edge_ip(sess.gateway_ip)
                closed_early = await self.close_session(sess.device_id, expected_session_id=sess.session_id)
                if closed_early:
                    await self._reset_local_go2rtc_raw_stream(sess.device_id)
                return

        idle_ticks = 0
        elapsed_since_refresh = 7.0
        tick_sec = 10.0
        while True:
            await asyncio.sleep(tick_sec)
            elapsed_since_refresh += tick_sec
            if (loop.time() - sess.started_mono) >= 25.0:
                if await self._has_active_go2rtc_consumer(sess.device_id):
                    idle_ticks = 0
                else:
                    idle_ticks += 1
                    if idle_ticks >= 6:
                        LOGGER.info("Closing idle PetKit WHEP session for %s (0 go2rtc consumers for 60s)", sess.device_id)
                        closed = await self.close_session(sess.device_id, expected_session_id=sess.session_id)
                        if closed:
                            await self._reset_local_go2rtc_raw_stream(sess.device_id, only_if_idle=True)
                        return
            if elapsed_since_refresh >= TOKEN_REFRESH_INTERVAL_SECONDS:
                elapsed_since_refresh = 0.0
                try:
                    client = await self._get_client()
                    if client is None:
                        continue
                    refreshed = await fetch_petkit_live_feed(client, sess.device_id, definition=1 if is_sd_val else 2)
                    if refreshed is not None:
                        await sess.agora_rtm.update_tokens(refreshed)
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    LOGGER.debug("RTM token refresh skipped for %s: %s", sess.device_id, exc)

    async def _fetch_agora_edges(self, live_feed: Any) -> AgoraResponse:
        http = await self._ensure_http()
        api = AgoraAPIClient(http)
        channel = str(getattr(live_feed, "channel_id", "") or getattr(live_feed, "channelId", ""))
        rtc_token = str(getattr(live_feed, "rtc_token", "") or getattr(live_feed, "rtcToken", ""))
        uid = int(getattr(live_feed, "uid", 0) or 0)
        loop = asyncio.get_running_loop()
        last_resp: AgoraResponse | None = None
        max_tries = 4 if self._penalized_edge_prefixes else 1
        for _ in range(max_tries):
            resp = await api.choose_server(
                app_id=AGORA_APP_ID,
                token=rtc_token,
                channel_name=channel,
                user_id=uid,
                service_flags=[
                    SERVICE_IDS["CHOOSE_SERVER"],
                    SERVICE_IDS["CLOUD_PROXY_FALLBACK"],
                ],
            )
            if resp is not None and resp.addresses:
                last_resp = resp
                if self._reorder_agora_edges(resp, loop.time()):
                    return resp
        if last_resp is None or not last_resp.addresses:
            raise RuntimeError(f"No Agora edge servers returned for channel {channel}")
        return last_resp

    async def create_session(self, device_id: str, offer_sdp: str, *, default_sd: bool = True) -> tuple[str, str]:
        did = str(device_id)
        client = await self._get_client()
        if client is None:
            raise RuntimeError("PetKit client is not configured")

        loop = asyncio.get_running_loop()
        t0 = loop.time()

        async with self._get_device_lock(did):
            await self._close_session_unlocked(did)
            is_sd_val = self.get_is_sd(did, default_sd=default_sd)
            self._device_is_sd.setdefault(did, is_sd_val)

            async with self._lock:
                waking = self._waking_rtm.pop(did, None)

            reuse_waking = False
            if waking is not None:
                age = loop.time() - waking.started_mono
                rtm_failed = (
                    waking.rtm_start_task.done()
                    and (
                        waking.rtm_start_task.cancelled()
                        or waking.rtm_start_task.exception() is not None
                        or waking.rtm_start_task.result() is False
                    )
                )
                if waking.is_sd_val == is_sd_val and age < 18.0 and not rtm_failed:
                    reuse_waking = True
                else:
                    if not waking.rtm_start_task.done():
                        waking.rtm_start_task.cancel()
                    await asyncio.gather(
                        waking.rtm_start_task,
                        waking.agora_rtm.stop_live(send_stop=True),
                        return_exceptions=True,
                    )
                    waking = None

            session_id = secrets.token_hex(16)

            def _on_lost(sid: str = session_id) -> None:
                asyncio.create_task(self._handle_upstream_connection_lost(did, expected_session_id=sid))

            if reuse_waking and waking is not None:
                live_feed = waking.live_feed
                agora_rtm = waking.agora_rtm
                agora_rtm._on_heartbeat_lost = _on_lost
                rtm_start_task = waking.rtm_start_task
                agora_resp = waking.agora_resp
                if not self._reorder_agora_edges(agora_resp, loop.time()):
                    agora_resp = await self._fetch_agora_edges(live_feed)
                started_mono = waking.started_mono
            else:
                try:
                    live_feed = await fetch_petkit_live_feed(client, did, definition=1 if is_sd_val else 2)
                except Exception as exc:
                    err_s = f"{exc.__class__.__name__} {exc}".lower()
                    if any(k in err_s for k in ("session", "expired", "401", "auth", "login")):
                        try:
                            client = await self._get_client(force_refresh=True)
                        except TypeError:
                            client = await self._get_client()
                        if client is None:
                            raise
                        live_feed = await fetch_petkit_live_feed(client, did, definition=1 if is_sd_val else 2)
                    else:
                        raise
                if live_feed is None:
                    raise RuntimeError(f"PetKit live feed unavailable for device {did}")
                agora_rtm = AgoraRTMSignaling(AGORA_APP_ID, is_sd=is_sd_val, on_heartbeat_lost=_on_lost)
                rtm_start_task = asyncio.create_task(agora_rtm.start_live(live_feed))
                started_mono = loop.time()
                try:
                    agora_resp = await self._fetch_agora_edges(live_feed)
                except Exception:
                    if not rtm_start_task.done():
                        rtm_start_task.cancel()
                    await asyncio.gather(rtm_start_task, agora_rtm.stop_live(send_stop=True), return_exceptions=True)
                    raise

            agora_handler: AgoraWebSocketHandler | None = None
            try:
                async def _refresh_rtc_token() -> str | None:
                    refreshed = await fetch_petkit_live_feed(client, did, definition=1 if is_sd_val else 2)
                    if refreshed is None:
                        return None
                    await agora_rtm.update_tokens(refreshed)
                    return getattr(refreshed, "rtc_token", None)

                # Respond within go2rtc's 5.0s internal HTTP WHEP Client.Timeout while keeping _waking_rtm warm across retries
                budget_left = max(1.0, 4.3 - (loop.time() - t0))
                agora_handler = AgoraWebSocketHandler(
                    rtc_token_provider=_refresh_rtc_token,
                    prefer_instant_video=True,
                    subscribe_retry_delay=1.0,
                    subscribe_retry_attempts=3,
                    declare_remote_video_ssrc=True,
                    disable_audio_answer=True,
                    enable_rtx=False,
                    early_answer_timeout=budget_left,
                    allow_unannounced_early_answer=False,
                    on_connection_lost=_on_lost,
                )
                for line in offer_sdp.splitlines():
                    s = line.strip()
                    if s.startswith("a=candidate:"):
                        agora_handler.add_ice_candidate(SimpleIceCandidate(candidate=s.removeprefix("a=")))

                answer_sdp = await agora_handler.connect_and_join(
                    live_feed=live_feed,
                    offer_sdp=offer_sdp,
                    session_id=session_id,
                    app_id=AGORA_APP_ID,
                    agora_response=agora_resp,
                )
                if not answer_sdp:
                    gw_failed = str(getattr(agora_handler, "connected_gateway_ip", "") or "")
                    if gw_failed:
                        self._penalize_edge_ip(gw_failed, ttl_sec=3600.0)
                        self._reorder_agora_edges(agora_resp, loop.time())
                    if (loop.time() - started_mono) < 16.0:
                        agora_rtm._on_heartbeat_lost = None
                        await agora_handler.disconnect()
                        async with self._lock:
                            self._waking_rtm[did] = _WakingRtmState(
                                device_id=did,
                                is_sd_val=is_sd_val,
                                live_feed=live_feed,
                                agora_rtm=agora_rtm,
                                rtm_start_task=rtm_start_task,
                                agora_resp=agora_resp,
                                started_mono=started_mono,
                            )
                        raise RuntimeError(f"PetKit {did} camera still waking up")
                    raise RuntimeError("Agora negotiation returned empty SDP answer")
            except Exception as exc:
                if "still waking up" in str(exc):
                    raise
                if not rtm_start_task.done():
                    rtm_start_task.cancel()
                tasks = [rtm_start_task, agora_rtm.stop_live(send_stop=True)]
                if agora_handler is not None:
                    tasks.append(agora_handler.disconnect())
                await asyncio.gather(*tasks, return_exceptions=True)
                raise

            sess = AgoraUpstreamSession(
                session_id=session_id,
                device_id=did,
                agora_handler=agora_handler,
                agora_rtm=agora_rtm,
                app_id=AGORA_APP_ID,
                channel_id=str(getattr(live_feed, "channel_id", "") or getattr(live_feed, "channelId", "")),
                rtc_token=str(getattr(live_feed, "rtc_token", "") or getattr(live_feed, "rtcToken", "")),
                uid=int(getattr(live_feed, "uid", 0) or 0),
                gateway_ip=str(getattr(agora_handler, "connected_gateway_ip", "") or ""),
                started_mono=loop.time(),
                rtm_start_task=rtm_start_task,
            )
            sess.refresh_task = asyncio.create_task(self._refresh_tokens_loop(sess, is_sd_val))
            async with self._lock:
                self._sessions[did] = sess

            def _watch_rtm_start(fut: asyncio.Task[bool], sid: str = session_id) -> None:
                try:
                    ok = bool(fut.result())
                except asyncio.CancelledError:
                    return
                except Exception:
                    ok = False
                if not ok:
                    asyncio.create_task(self.close_session(did, expected_session_id=sid))

            rtm_start_task.add_done_callback(_watch_rtm_start)
            return session_id, answer_sdp

    async def _close_session_unlocked(
        self,
        device_id: str,
        *,
        expected_session_id: str | None = None,
        penalize_edge: bool = False,
    ) -> bool:
        async with self._lock:
            sess = self._sessions.get(device_id)
            if sess is None:
                return False
            if expected_session_id and sess.session_id != expected_session_id:
                return False
            self._sessions.pop(device_id, None)

        if penalize_edge and sess.gateway_ip:
            self._penalize_edge_ip(sess.gateway_ip)

        tasks: list[Any] = []
        if sess.refresh_task and not sess.refresh_task.done():
            sess.refresh_task.cancel()
        if sess.rtm_start_task and not sess.rtm_start_task.done():
            sess.rtm_start_task.cancel()
        tasks.append(sess.agora_rtm.stop_live(send_stop=True))
        tasks.append(sess.agora_handler.disconnect())
        await asyncio.gather(*tasks, return_exceptions=True)
        return True

    async def close_session(
        self,
        device_id: str,
        *,
        expected_session_id: str | None = None,
        penalize_edge: bool = False,
    ) -> bool:
        did = str(device_id)
        async with self._get_device_lock(did):
            return await self._close_session_unlocked(
                did,
                expected_session_id=expected_session_id,
                penalize_edge=penalize_edge,
            )

    async def shutdown(self) -> None:
        async with self._lock:
            ids = list(set(self._sessions.keys()) | set(self._waking_rtm.keys()))
        for did in ids:
            await self.close_session(did)
            await self._close_waking_rtm(did)
        if self._http_session and not self._http_session.closed:
            await self._http_session.close()
