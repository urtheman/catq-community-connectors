# CATQ Community Connectors (`Sidecar Connector v1`)

[中文说明 (Gitee 国内高速源)](./README.zh-CN.md) | **English (GitHub)**

Independent, community-maintained **MIT-licensed** out-of-process hardware bridge sidecars implementing the open **Sidecar Connector v1 Loopback HTTP SPI** for self-hosted [CATQ](https://catqos.pages.dev/) appliances and NAS Docker deployments.

> **Legal & Trademark Disclaimer**: This repository is an independent, non-commercial community interoperability project licensed under MIT. It is **not** affiliated with, endorsed by, or sponsored by PETKIT, EZVIZ (Hikvision), Xiaomi (Mijia), or any other third-party hardware manufacturer. All product and company names are trademarks of their respective holders and are used strictly for nominative compatibility identification. Users run these connectors locally on their own hardware using their own device credentials at their own discretion.

---

## Architecture & Security Boundary

- **100% Out-of-Process & Local-Only**: Connectors run as isolated sidecar containers bound exclusively to `127.0.0.1` (or a private Docker service network). No raw video, audio, or account credentials are ever transmitted to CATQ servers.
- **Dynamic Form Schema (`Sidecar Connector v1`)**: Each sidecar exposes `GET /v1/manifest` (declaring capabilities, stream yield policies, and dynamic credential form fields), `POST /v1/configure`, `GET /v1/devices`, and `POST /v1/action`. The clean-room CATQ core contains **zero** vendor SDKs or hardcoded brand login forms.

## Available Sidecars

| Connector | Default Port | Image (Overseas GHCR) | Image (Mainland China Tencent TCR) | Supported Capabilities |
| :--- | :---: | :--- | :--- | :--- |
| **`sidecar-petkit`** | `18195` | `ghcr.io/urtheman/sidecar-petkit:latest` | `ccr.ccs.tencentyun.com/catqos/sidecar-petkit:latest` | Feeder 10/20/30g remote dispense, meal counter, litter clean/level/light, on-demand WHEP stream with automatic official-app conflict yield |
| **`sidecar-ezviz`** | `18196` | `ghcr.io/urtheman/sidecar-ezviz:latest` | `ccr.ccs.tencentyun.com/catqos/sidecar-ezviz:latest` | PTZ motor control, IR mode & status switches alongside local verification-code RTSP streaming |
| **`sidecar-xiaomi`** | `18197` | `ghcr.io/urtheman/sidecar-xiaomi:latest` | `ccr.ccs.tencentyun.com/catqos/sidecar-xiaomi:latest` | Local LAN `miIO / MIoT` token control for Mijia smart feeders, water fountains, and smart plugs |

## Quick Start (Docker Compose)

1. Copy [`compose.sidecars.yaml`](./compose.sidecars.yaml) alongside your main `catq-core` `compose.yaml`.
2. Start only the sidecar profiles you own, e.g.:
   ```bash
   docker compose -f compose.yaml -f compose.sidecars.yaml --profile petkit up -d
   ```
3. Set `CATHUB_PLUGIN_SIDECARS=petkit=http://127.0.0.1:18195` on `catq-core`.
4. **PETKIT Important Note**: Always create a **secondary PETKIT account**, share your devices from your primary account to the secondary account in the official PETKIT app, and configure the secondary account here to avoid single-session login kickouts.
