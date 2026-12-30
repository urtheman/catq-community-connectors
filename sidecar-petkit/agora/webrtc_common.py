"""Standalone Agora WebRTC common helper (decoupled from Home Assistant)."""

from __future__ import annotations

from typing import Any

from .const import LOGGER


async def fetch_petkit_live_feed(client: Any, device_id: int | str, definition: int = 2) -> Any:
    """Fetch PetKit LiveFeed credentials directly via pypetkitapi PetKitClient."""
    from http import HTTPMethod
    from pypetkitapi import LiveFeed

    did = int(device_id)
    entity = client.petkit_entities.get(did)
    if entity is None or getattr(entity, "device_nfo", None) is None:
        await client.get_devices_data()
        entity = client.petkit_entities.get(did)
    if entity is None or getattr(entity, "device_nfo", None) is None:
        raise RuntimeError(f"PetKit device {did} not found on account")

    dtype = entity.device_nfo.device_type
    params = LiveFeed.query_param(entity.device_nfo, entity)
    params["definition"] = int(definition)
    resp = await client.req.request(
        method=HTTPMethod.GET,
        url=f"{dtype}/{LiveFeed.get_endpoint(dtype)}",
        params=params,
        headers=await client.get_session_id(),
    )
    if isinstance(resp, dict) and resp.get("channelId"):
        lf = LiveFeed.model_validate(resp)
        entity.live_feed = lf
        return lf
    return getattr(entity, "live_feed", None)
