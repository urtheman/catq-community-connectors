"""Optional native Agora custom-PT=69 audio bridge or sidecar proxy for PetKit cameras (zero bloat when absent)."""

from __future__ import annotations

import os
import struct
from typing import Any

try:
    from agora.rtc.agora_service import AgoraService  # type: ignore[import-not-found]
    AGORA_SDK_AVAILABLE = AgoraService is not None
except Exception:
    AGORA_SDK_AVAILABLE = False


def wav_streaming_header(sample_rate: int = 16000, channels: int = 1) -> bytes:
    """Return 44-byte streaming RIFF/WAVE header (`0xFFFFFFFF` unbounded size) for 16-bit PCM."""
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
    """Return optional external `petkit-audio` sidecar base URL (e.g. `http://127.0.0.1:8099`) if configured."""
    return os.environ.get("CATHUB_PETKIT_AUDIO_URL", "").strip().rstrip("/")


def is_petkit_audio_enabled() -> bool:
    return bool(AGORA_SDK_AVAILABLE or petkit_audio_sidecar_url())


def audio_health_status(whep_manager: Any) -> dict[str, Any]:
    return {
        "ok": True,
        "agora_sdk_available": AGORA_SDK_AVAILABLE,
        "sidecar_url": petkit_audio_sidecar_url(),
        "enabled": is_petkit_audio_enabled(),
        "qualities": whep_manager.get_qualities() if whep_manager else {},
    }
