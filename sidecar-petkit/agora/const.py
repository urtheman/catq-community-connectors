"""Standalone constants for HA-free PetKit Agora WebRTC & Aliyun MQTT bridge."""

from __future__ import annotations

import logging

DOMAIN = "cathub_petkit"
AGORA_APP_ID = "244c49951296440cbc1e3b937bf5e410"
DEFAULT_SCAN_INTERVAL = 60
SCAN_INTERVAL_SLOW = 300
LOGGER = logging.getLogger("cathub.drivers.petkit")
