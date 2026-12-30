# CATQ 社区开源硬件连接器仓库（`Sidecar Connector v1`）

**中文说明（Gitee 码云 / 腾讯云 TCR 国内高速源）** | [English (GitHub)](./README.md) | [完整图文用户手册](https://catqos.pages.dev/guide.html#community-connectors)

本仓库托管遵循 **`MIT` 开源协议** 的独立第三方本地硬件桥接容器（Sidecar），均支持 **`linux/amd64` + `linux/arm64` 双架构**，通过标准本地回环 HTTP 接口（`Sidecar Connector v1`）为自家部署的 NAS（飞牛 `fnOS` / 极空间 `ZOS` / 绿联 `UGOS Pro` / 群晖 `DSM`）、Mac mini、Linux 主机或猫控微盒提供存量智能宠具接入能力。

> **独立开源与商标合理使用声明**：本项目为独立的非商业开源互操作工具，**非**小佩（PETKIT）、萤石（EZVIZ）、小米/米家（Xiaomi）等品牌的官方出品，亦与上述厂商无任何商业合作或隶属关系。文中提及的品牌名称仅用于指示性说明设备兼容范围。所有连接器容器 **100% 运行在用户自家局域网设备内**（默认仅监听 `127.0.0.1` 本机回环），设备账号凭据仅由用户自行在本地保存使用。

---

## 一、国内高速公有镜像地址（免登录 / 免翻墙直拉）

| 连接器目录 | 本地回环端口 | 国内腾讯云 TCR 公有镜像 (`amd64` + `arm64`) | 覆盖能力 |
| :--- | :---: | :--- | :--- |
| **`sidecar-petkit/`** | `18195` | `ccr.ccs.tencentyun.com/catqos/sidecar-petkit:latest` | 小佩智能喂食器（远程加餐/缺粮与进食传感器对账）、智能猫厕所（实时流 WHEP 桥接/180°云台/铲屎/补光/称重 + 官方 App 查看时自动礼让） |
| **`sidecar-ezviz/`** | `18196` | `ccr.ccs.tencentyun.com/catqos/sidecar-ezviz:latest` | 萤石常电云台摄像机方向微调与红外状态开关（纯看画面可直接用机身底贴 6 位大写验证码走局域网 RTSP，无需装此容器） |
| **`sidecar-xiaomi/`** | `18197` | `ccr.ccs.tencentyun.com/catqos/sidecar-xiaomi:latest` | 米家本地 `miIO / MIoT` 局域网 Token 控制（智能宠物喂食器、智能饮水机、米家智能插座） |

---

## 二、分平台部署与网络关联步骤

> **重要网络原则**：连接器默认开启本机回环安全保护（非 `127.0.0.1` 来源请求直接拒绝 `HTTP 403`）。因此连接器必须与 `cathub` 主容器**共享同一回环网络**（Compose 下使用 `network_mode: "service:cathub"`，或纯图形模式下两者均设为 `host` 网络），切勿使用两个互不共享回环的独立桥接容器。

### 1. 飞牛 fnOS / 绿联 UGOS Pro / 群晖 DSM（图形化 Compose）
在您原有的猫控 Compose 项目中：
1. 在主服务 `cathub` 的 `environment:` 中按需声明启用的连接器（多个用英文逗号连接）：
   ```yaml
   CATHUB_PLUGIN_SIDECARS: petkit=http://127.0.0.1:18195
   ```
2. 将 [`compose.sidecars.cn.yaml`](./compose.sidecars.cn.yaml) 中您需要的那一个服务块（例如 `catq-sidecar-petkit`，注意删掉 `profiles:` 行以便默认随项目启动，并确保 `network_mode: "service:cathub"` 与您的主服务名一致）粘贴至 `services:` 底部，点击**重新构建 / 部署**。

### 2. 极空间 ZOS（Compose 模式或纯图形单容器模式）
- **Compose 模式**：操作与上方飞牛/绿联完全相同。
- **纯图形向导单容器模式**（无 `service:cathub` 选项时）：
  1. 将主容器 `cathub` 与新建连接器容器（拉取 `ccr.ccs.tencentyun.com/catqos/sidecar-petkit:latest`）的网络模式**均勾选为 `host`（使用宿主机网络）**，内存限制填 `128 MB`；
  2. 在主容器 `cathub` 环境变量中添加 `CATHUB_PLUGIN_SIDECARS=petkit=http://127.0.0.1:18195` 并重启主容器即可通过极空间本机 `127.0.0.1` 互通。

### 3. Mac mini / macOS（OrbStack 或 Docker Desktop）与 Linux 命令行
- **macOS 注意事项**：macOS Docker 运行在轻量虚拟机内，请保持 `cathub` 主服务使用 `ports: 18480:18480` 映射，让 Sidecar 通过 `network_mode: "service:cathub"` 共享主容器回环网（勿在 macOS 改用 `host` 网络）。
- 进入存放 `compose.cn.yaml` 与 `compose.sidecars.cn.yaml` 的目录执行：
  ```bash
  CATHUB_PLUGIN_SIDECARS=petkit=http://127.0.0.1:18195 \
    docker compose -f compose.cn.yaml -f compose.sidecars.cn.yaml --profile petkit up -d
  ```
  *(如需同时启用萤石或米家，追加 `--profile ezviz --profile xiaomi` 并在 `CATHUB_PLUGIN_SIDECARS` 补上 `,ezviz=http://127.0.0.1:18196,xiaomi=http://127.0.0.1:18197`。)*

### 4. 猫控微盒（Armbian `arm64`）
- 猫控微盒出厂默认不预装任何第三方私有协议容器（App 内图形一键挂载入口尚在排期开发中，现阶段未开放）。
- 若仅用普联/水星/海康/Tapo 等标准 ONVIF 摄像机或萤石 6 位验证码直连 RTSP，开箱即用无需连接器；进阶内测用户若需在微盒启用小佩/米家连接器，可通过局域网 SSH 登录微盒进入 `/opt/cathub`，在 `data/.env` 写入 `CATHUB_PLUGIN_SIDECARS=petkit=http://127.0.0.1:18195` 后执行：
  ```bash
  docker compose --profile petkit up -d && docker compose up -d cathub
  ```

---

## 三、在 iOS「猫控」App 内登录同步设备

1. **小佩用户必做前置动作（共享副账号防互踢）**：小佩限制同账号单点登录，请用第二个手机号/邮箱注册**「小佩副账号」**，在日常主号「小佩宠物」App 内将喂食器/猫厕所**共享**给副号，仅将**副号**填入下方表单。
2. 打开 iOS「猫控」App → **我的 → 设备管理 → 展开「+ 添加摄像头」**。
3. 当主程序识别到本机 Sidecar 在线后，卡片顶部会**自动出现切换标签**（`标准局域网摄像机` / `小佩...` / `萤石...` / `米家...`）。
4. 切换到对应扩展标签，按动态表单填入凭据（小佩填副号+密码+`CN`；米家填路由器静态绑定的设备局域网 `IP` + 32 位十六进制本地 `miIO Token`），点击**「连接并同步设备」**，导入后核对每台设备所在的房间标签即告完成。
