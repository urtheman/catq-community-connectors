"""MIT Open-Source Community Sidecar Connector v1 manifest descriptors for PetKit feeders & litter boxes."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

PETKIT_CAPABILITY_TRAITS: dict[str, Any] = {
    "exclusive_on_demand_stream": True,
    "external_meal_weight_events": True,
    "supports_sidecar_ptz": True,
    "supports_whep": True,
    "supports_remote_feed": True,
    "supports_litter_controls": True,
}

PETKIT_CONFIG_FORM_SCHEMA: list[dict[str, Any]] = [
    {
        "key": "username",
        "label": "设备云账号",
        "type": "text",
        "required": True,
        "secret": True,
        "placeholder": "手机号或邮箱",
    },
    {
        "key": "password",
        "label": "登录密码",
        "type": "password",
        "required": True,
        "secret": True,
        "placeholder": "账号密码",
    },
    {
        "key": "region",
        "label": "服务地区",
        "type": "text",
        "required": False,
        "default": "CN",
        "placeholder": "CN",
    },
]


@dataclass(frozen=True)
class CommunityPluginDescriptor:
    plugin_id: str
    domain: str
    name: str
    summary: str
    provider: str
    device_kinds: tuple[str, ...]
    capabilities: tuple[str, ...]
    capability_traits: dict[str, Any]
    config_form_schema: list[dict[str, Any]]

    def to_dict(self) -> dict[str, Any]:
        return {
            "plugin_id": self.plugin_id,
            "domain": self.domain,
            "name": self.name,
            "summary": self.summary,
            "tier": "community_connector",
            "layer": "native",
            "default_enabled": True,
            "toggleable": True,
            "commercial_clean_safe": False,
            "capabilities": list(self.capabilities),
            "capability_traits": dict(self.capability_traits),
            "config_form_schema": list(self.config_form_schema),
            "provider": self.provider,
            "device_kinds": list(self.device_kinds),
        }


COMMUNITY_DEVICE_PLUGINS: tuple[CommunityPluginDescriptor, ...] = (
    CommunityPluginDescriptor(
        plugin_id="petkit_feeder",
        domain="device",
        name="小佩智能喂食器连接器",
        summary="远程定量出粮、呼唤猫咪语音、缺粮与进食计数传感器接入",
        provider="petkit",
        device_kinds=("feeder",),
        capabilities=("remote_feed", "feeder_sound", "food_low_sensor", "eat_counter", "exclusive_on_demand_stream"),
        capability_traits={
            "exclusive_on_demand_stream": True,
            "external_meal_weight_events": True,
            "supports_remote_feed": True,
        },
        config_form_schema=PETKIT_CONFIG_FORM_SCHEMA,
    ),
    CommunityPluginDescriptor(
        plugin_id="petkit_litter",
        domain="device",
        name="小佩智能猫厕所连接器",
        summary="实时画面、180° 水平云台、立即铲屎、抚平猫砂、舱内补光灯与称重传感接入",
        provider="petkit",
        device_kinds=("litter",),
        capabilities=(
            "live_whep_video",
            "horiz_ptz_180",
            "auto_clean",
            "level_litter",
            "cabin_light",
            "weight_sensor",
            "exclusive_on_demand_stream",
        ),
        capability_traits={
            "exclusive_on_demand_stream": True,
            "external_meal_weight_events": True,
            "supports_sidecar_ptz": True,
            "supports_litter_controls": True,
        },
        config_form_schema=PETKIT_CONFIG_FORM_SCHEMA,
    ),
)
