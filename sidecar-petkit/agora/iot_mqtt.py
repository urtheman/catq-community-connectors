"""HA-free PetKit Aliyun IoT MQTT event listener triggering instant device state callbacks."""

from __future__ import annotations

import hashlib
import hmac
import json
import logging
import ssl
import threading
import time
from typing import Any, Callable

LOGGER = logging.getLogger("cathub.drivers.petkit.mqtt")

try:
    import paho.mqtt.client as mqtt
    from paho.mqtt.enums import CallbackAPIVersion
except ImportError:  # pragma: no cover
    mqtt = None
    CallbackAPIVersion = None

_ALIYUN_IOT_ROOT_CA = """-----BEGIN CERTIFICATE-----
MIID3zCCAsegAwIBAgISfiX6mTa5RMUTGSC3rQhnestIMA0GCSqGSIb3DQEBCwUA
MHcxCzAJBgNVBAYTAkNOMREwDwYDVQQIDAhaaGVqaWFuZzERMA8GA1UEBwwISGFu
Z3pob3UxEzARBgNVBAoMCkFsaXl1biBJb1QxEDAOBgNVBAsMB1Jvb3QgQ0ExGzAZ
BgNVBAMMEkFsaXl1biBJb1QgUm9vdCBDQTAgFw0yMzA3MDQwNjM2NThaGA8yMDUz
MDcwNDA2MzY1OFowdzELMAkGA1UEBhMCQ04xETAPBgNVBAgMCFpoZWppYW5nMREw
DwYDVQQHDAhIYW5nemhvdTETMBEGA1UECgwKQWxpeXVuIElvVDEQMA4GA1UECwwH
Um9vdCBDQTEbMBkGA1UEAwwSQWxpeXVuIElvVCBSb290IENBMIIBIjANBgkqhkiG
9w0BAQEFAAOCAQ8AMIIBCgKCAQEAoK//6vc2oXhnvJD7BVhj6grj7PMlN2N4iNH4
GBmLmMdkF1z9eQLjksYc4Zid/FX67ypWFtdycOei5ec0X00m53Gvy4zLGBo2uKgi
T9IxMudmt95bORZbaph4VK82gPNU4ewbiI1q2loRZEHRdyPORTPpvNLHu8DrYBnY
Vg5feEYLLyhxg5M1UTrT/30RggHpaa0BYIPxwsKyylQ1OskOsyZQeOyPe8t8r2D4
RBpUGc5ix4j537HYTKSyK3Hv57R7w1NzKtXoOioDOm+YySsz9sTLFajZkUcQci4X
aedyEeguDLAIUKiYicJhRCZWljVlZActorTgjCY4zRajodThrQIDAQABo2MwYTAO
BgNVHQ8BAf8EBAMCAQYwDwYDVR0TAQH/BAUwAwEB/zAdBgNVHQ4EFgQUkWHoKi2h
DlS1/rYpcT/Ue+aKhP8wHwYDVR0jBBgwFoAUkWHoKi2hDlS1/rYpcT/Ue+aKhP8w
DQYJKoZIhvcNAQELBQADggEBADrrLcBY7gDXN8/0KHvPbGwMrEAJcnF9z4MBxRvt
rEoRxhlvRZzPi7w/868xbipwwnksZsn0QNIiAZ6XzbwvIFG01ONJET+OzDy6ZqUb
YmJI09EOe9/Hst8Fac2D14Oyw0+6KTqZW7WWrP2TAgv8/Uox2S05pCWNfJpRZxOv
Lr4DZmnXBJCMNMY/X7xpcjylq+uCj118PBobfH9Oo+iAJ4YyjOLmX3bflKIn1Oat
-----END CERTIFICATE-----"""


def build_aliyun_mqtt_auth(product_key: str, device_name: str, device_secret: str, client_id: str) -> tuple[str, str, str]:
    """Compute Aliyun IoT HMAC-SHA1 MQTT credentials."""
    ts = str(int(time.time() * 1000))
    sign_content = f"clientId{client_id}deviceName{device_name}productKey{product_key}timestamp{ts}"
    password = hmac.new(device_secret.encode("utf-8"), sign_content.encode("utf-8"), hashlib.sha1).hexdigest()
    full_client_id = f"{client_id}|securemode=2,signmethod=hmacsha1,timestamp={ts}|"
    username = f"{device_name}&{product_key}"
    return full_client_id, username, password


class StandalonePetkitMQTT:
    """Lightweight MQTT client listening to PetKit real-time device triggers without Home Assistant."""

    def __init__(self, on_event: Callable[[str, dict[str, Any]], None] | None = None) -> None:
        self.on_event = on_event
        self._client: Any = None
        self._connected = False
        self._lock = threading.Lock()

    @property
    def connected(self) -> bool:
        return self._connected

    def start(self, host: str, port: int, product_key: str, device_name: str, device_secret: str, topics: list[str]) -> bool:
        if mqtt is None or not (host and product_key and device_name and device_secret):
            return False
        cid, user, pwd = build_aliyun_mqtt_auth(product_key, device_name, device_secret, f"cathub_{device_name}")
        cli = mqtt.Client(CallbackAPIVersion.VERSION2, client_id=cid) if CallbackAPIVersion else mqtt.Client(client_id=cid)
        cli.username_pw_set(user, pwd)
        ctx = ssl.create_default_context()
        try:
            ctx.load_verify_locations(cadata=_ALIYUN_IOT_ROOT_CA)
        except ssl.SSLError:
            pass
        cli.tls_set_context(ctx)

        def _on_connect(c: Any, _ud: Any, _fl: Any, rc: Any, *_extra: Any) -> None:
            ok = (rc == 0) if isinstance(rc, int) else (getattr(rc, "value", 1) == 0)
            self._connected = ok
            if ok:
                for t in topics:
                    c.subscribe(t, qos=0)

        def _on_disconnect(*_args: Any) -> None:
            self._connected = False

        def _on_message(_c: Any, _ud: Any, msg: Any) -> None:
            try:
                payload = json.loads(msg.payload.decode("utf-8", "ignore"))
            except Exception:
                payload = {"raw": msg.payload.decode("utf-8", "ignore")}
            if self.on_event is not None:
                self.on_event(str(msg.topic), payload if isinstance(payload, dict) else {"data": payload})

        cli.on_connect = _on_connect
        cli.on_disconnect = _on_disconnect
        cli.on_message = _on_message
        with self._lock:
            self._client = cli
        cli.connect_async(host, int(port or 8883), keepalive=60)
        cli.loop_start()
        return True

    def stop(self) -> None:
        with self._lock:
            cli = self._client
            self._client = None
        self._connected = False
        if cli is not None:
            try:
                cli.loop_stop()
                cli.disconnect()
            except Exception:
                pass
