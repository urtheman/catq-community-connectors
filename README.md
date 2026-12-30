# CATQ Community Connectors (`Sidecar Connector v1`)

[中文说明 (Gitee 国内高速源)](./README.zh-CN.md) | **English (GitHub)** | [Full User Guide](https://catqos.pages.dev/guide-en.html#sidecars)

Independent, community-maintained **MIT-licensed** out-of-process hardware bridge sidecars (`linux/amd64` + `linux/arm64` multi-arch) implementing the open **Sidecar Connector v1 Loopback HTTP SPI** for self-hosted [CATQ](https://catqos.pages.dev/) Docker deployments (Synology, Unraid, Portainer, Proxmox, Linux, macOS, QNAP, fnOS/UGOS/ZOS) and CATQ Mini-Box appliances.

> **Legal & Trademark Disclaimer**: This repository is an independent, non-commercial community interoperability project licensed under MIT. It is **not** affiliated with, endorsed by, or sponsored by PETKIT, EZVIZ (Hikvision), Xiaomi (Mijia), or any other third-party hardware manufacturer. All product and company names are trademarks of their respective holders and are used strictly for nominative compatibility identification. Users run these connectors locally on their own hardware using their own device credentials at their own discretion.

---

## Architecture & Loopback Security Boundary

- **100% Out-of-Process & Loopback-Only**: Each sidecar binds strictly to `127.0.0.1` (`HTTP 403` for non-loopback requests) so LAN guests cannot bypass CATQ PIN roles. Therefore, sidecars **must share the same network namespace** as your `cathub` container (`network_mode: "service:cathub"` in Compose, `--net=container:cathub` in Docker CLI/Unraid, or `network_mode: host` on both containers on Linux).
- **Dynamic Form Schema (`Sidecar Connector v1`)**: Each sidecar exposes `GET /v1/manifest` (declaring capability traits and dynamic login fields), `/v1/discover`, `/v1/snapshot`, and `/v1/action`. Clean-room CATQ core images and the iOS app contain **zero** vendor SDKs or hardcoded brand forms.

## Public Multi-Arch Container Images (`linux/amd64` + `linux/arm64`)

| Connector | Default Port | Global Image (GHCR) | Mainland China Mirror (Tencent TCR) | Supported Capabilities |
| :--- | :---: | :--- | :--- | :--- |
| **`sidecar-petkit`** | `18195` | `ghcr.io/urtheman/sidecar-petkit:latest` | `ccr.ccs.tencentyun.com/catqos/sidecar-petkit:latest` | Feeder remote dispense & meal counter reconciliation, smart litter clean/level/light/weight, on-demand WHEP stream with automatic official-app conflict yield |
| **`sidecar-ezviz`** | `18196` | `ghcr.io/urtheman/sidecar-ezviz:latest` | `ccr.ccs.tencentyun.com/catqos/sidecar-ezviz:latest` | PTZ motor control, IR day/night & hardware switches alongside local verification-code RTSP streaming |
| **`sidecar-xiaomi`** | `18197` | `ghcr.io/urtheman/sidecar-xiaomi:latest` | `ccr.ccs.tencentyun.com/catqos/sidecar-xiaomi:latest` | Local LAN `miIO / MIoT` UDP token control for Mijia smart feeders, water fountains, and smart plugs |

---

## Platform-by-Platform Setup

### 1. Docker Compose (Linux, macOS OrbStack / Docker Desktop, Portainer Stacks)
1. Place [`compose.sidecars.yaml`](./compose.sidecars.yaml) next to your main `compose.yaml` (where the CATQ service is named `cathub`; override `CATQ_CORE_SERVICE` if you renamed it).
2. Start only the sidecar profiles you need and pass `CATHUB_PLUGIN_SIDECARS` to `cathub`:
   ```bash
   CATHUB_PLUGIN_SIDECARS=petkit=http://127.0.0.1:18195 \
     docker compose -f compose.yaml -f compose.sidecars.yaml --profile petkit up -d
   ```
   *(Note for macOS: Keep `ports: 18480:18480` on `cathub` and `network_mode: "service:cathub"` on sidecars—do not use `network_mode: host` on macOS Docker VMs.)*

### 2. Synology Container Manager / QNAP Container Station / UGOS / fnOS
Edit your CATQ project YAML, add `CATHUB_PLUGIN_SIDECARS=petkit=http://127.0.0.1:18195` (comma-separated if enabling multiple) under `cathub.environment`, paste the desired service block from `compose.sidecars.yaml` (removing the `profiles:` line so it starts automatically with the project), and click **Build / Deploy**.

### 3. Unraid
- **Compose Manager**: Deploy the combined Compose stack above.
- **Native Unraid Docker Template**: Enable **Advanced View** on the sidecar container, set **Network Type** to `None`, add `--net=container:cathub` to **Extra Parameters**, and add `CATHUB_PLUGIN_SIDECARS=petkit=http://127.0.0.1:18195` to your `cathub` container variables.

### 4. CATQ Mini-Box (`arm64` Appliance)
- By design, CATQ Mini-Box ships clean-room out of the box with **zero pre-installed third-party vendor connectors** (in-app one-tap sidecar provisioning UI is scheduled for a future update and is not yet active in the current build).
- Standard ONVIF/RTSP cameras work immediately out of the box. Advanced beta testers who wish to attach a sidecar on Mini-Box can SSH into `/opt/cathub`, add `CATHUB_PLUGIN_SIDECARS=petkit=http://127.0.0.1:18195` to `data/.env`, and run `docker compose --profile petkit up -d && docker compose up -d cathub`.

---

## Connecting & Syncing Inside the iOS App (`CATQ: Home Cat Monitor`)

1. **PETKIT Mandatory Secondary Shared Account**: PETKIT enforces single-session login per account. Register a **secondary PETKIT account**, share your feeder/litter box from your primary account to the secondary account inside the official PETKIT app, and use **only the secondary account** here.
2. Open the iOS app → **Me → Devices → expand `+ Add Camera`**.
3. Once `cathub` detects the running loopback sidecar, a **segmented selector bar** automatically appears at the top of the card (`Generic ONVIF/RTSP` | `PETKIT...` | `EZVIZ...` | `Xiaomi...`).
4. Select your connector tab, fill in the dynamically rendered fields (e.g., PETKIT secondary account + password + region code `US`/`DE`/`GB`/`AU`; or Xiaomi static LAN IP + 32-hex local `miIO` token), tap **Connect & Sync Devices**, and verify the Room tag assigned to each imported device.
