# CATQ 社区开源硬件连接器仓库（`Sidecar Connector v1`）

**中文说明（Gitee 码云 / 腾讯云 TCR 国内源）** | [English (GitHub)](./README.md)

本仓库托管遵循 **`MIT` 开源协议** 的独立第三方本地硬件桥接容器（Sidecar），通过标准本地回环 HTTP 接口（`Sidecar Connector v1`）为自家部署的猫控微盒或家用 NAS（飞牛 `fnOS` / 极空间 / 绿联 / 群晖）提供存量智能宠具接入能力。

> **独立开源与商标合理使用声明**：本项目为独立的非商业开源互操作工具，**非**小佩（PETKIT）、萤石（EZVIZ）、小米/米家（Xiaomi）等品牌的官方出品，亦与上述厂商无任何商业合作或隶属关系。文中提及的品牌名称仅用于指示性说明设备兼容范围。所有连接器容器 **100% 运行在用户自家局域网设备内**，设备账号凭据仅由用户自行在本地保存使用。

---

## 一、国内高速镜像地址（免翻墙直拉）

| 连接器目录 | 本地端口 | 国内腾讯云 TCR 镜像地址 | 覆盖能力 |
| :--- | :---: | :--- | :--- |
| **`sidecar-petkit/`** | `18195` | `ccr.ccs.tencentyun.com/catqos/sidecar-petkit:latest` | 小佩智能喂食器（远程加餐/缺粮与进食传感器对账）、智能猫厕所（实时流 WHEP 桥接/180°云台/铲屎/补光/称重 + 官方 App 打开自动礼让） |
| **`sidecar-ezviz/`** | `18196` | `ccr.ccs.tencentyun.com/catqos/sidecar-ezviz:latest` | 萤石常电云台摄像机方向微调与红外状态开关（纯看画面可直接用机身 6 位大写验证码走局域网 RTSP，无需装此容器） |
| **`sidecar-xiaomi/`** | `18197` | `ccr.ccs.tencentyun.com/catqos/sidecar-xiaomi:latest` | 米家本地 `miIO / MIoT` 局域网 Token 控制（智能宠物喂食器、智能饮水机、米家智能插座） |

## 二、3 分钟挂载步骤

1. **小佩用户必做前置动作（防挤掉主号官方 App）**：注册第二个手机号/邮箱作为**「小佩副账号」**，在主号「小佩宠物」App 内将设备**共享**给副号，仅将**副号**填入本连接器。
2. **NAS 用户**：参考仓库内的 [`compose.sidecars.cn.yaml`](./compose.sidecars.cn.yaml) 添加对应 Sidecar 容器，并在主容器环境变量填入 `CATHUB_PLUGIN_SIDECARS=petkit=http://127.0.0.1:18195`（按实际启用项填写）。
3. **微盒用户**：在「猫控」App `我的 → 社区开源扩展` 中填入本仓库的 [`connectors.manifest.cn.json`](./connectors.manifest.cn.json) 地址，勾选对应模块由本机自动拉取启动。
