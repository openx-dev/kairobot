<p align="center">
  <img src="./docs/logo.svg" width="108" height="108" alt="KairoBot Logo" />
</p>

<h1 align="center">KairoBot — 开源国际化主权个人 AI Agent 操作系统</h1>

<p align="center">
  <b>可托付 · 可审计 · 端云协同 · 原生八国多语言 · 零第三方 Go 依赖的个人 AI 智能体平台</b><br/>
  融合 <b>xAI GrokBot</b>（全球多语言实时情报 · 深度研究 · 7 专员并发协同）与 <b>Meta Muse</b>（长期记忆主权 · 多日随行管家 · 端侧离线神经网络语音）
</p>

<p align="center">
  <b>🌐 文档语言：</b>
  <a href="./README.md">English</a> ·
  <a href="./README_ZH.md"><b>简体中文</b></a>
</p>

<p align="center">
  <a href="./docs/01_PRODUCT_OVERVIEW.md">产品全景与竞品对比</a> ·
  <a href="./docs/02_ARCHITECTURE_DEEP_DIVE.md">全栈技术架构深潜</a> ·
  <a href="./docs/03_API_AND_PROTOCOL_REFERENCE.md">API 与协议字典</a> ·
  <a href="./docs/04_SECONDARY_DEVELOPMENT_GUIDE.md">二次开发实战指南</a> ·
  <a href="./docs/05_BUILD_DEPLOY_AND_QA.md">编译部署与验收手册</a>
</p>

---

## 一、核心亮点

**KairoBot**（对话昵称：**Kairo**，源自古希腊语 *Kairos*——在关键时刻做出精准智慧行动）是一款面向全球用户的开源主权个人 AI Agent 操作系统：

1. **原生 8 国语言全栈国际化（`English` / `简体中文` / `繁體中文` / `日本語` / `한국어` / `Español` / `Français` / `Deutsch`）**：
   - 前端首次打开自动根据系统/浏览器语言匹配最佳语种，顶栏 `🌐` 一键实时热切换；
   - `X-App-Lang` 贯穿前后端 API、每日核验简报、12 大官方场景模板、Kairo 大模型回复语种指令、Android 系统分应用语言设置（`localeConfig`）以及原生 `TextToSpeech` 语音播报音色。
2. **纯 Go 1.24 标准库微内核 (`cmd/musegrokd`)**：`go.mod` 零第三方依赖，静态编译一套代码同时驱动 macOS / Linux / Windows 桌面端、Docker 云端多租户集群与 Android `arm64-v8a` 内嵌守护进程。
3. **12 态持久化 DAG 任务状态机 + 7 角色数字团队**：聊天输入框永不锁死，支持 `client_uuid` 幂等、`after_seq` 断线增量同步、父子共享原子预算账本及守护进程异常重启无损恢复。
4. **L0–L4 确定性安全策略与 `S06` 密码学审批单**：外发邮件等高敏动作强制绑定 `SHA-256 proposal_hash` 与一次性 `nonce`（篡改参数立即 `409 APPROVAL_MISMATCH`）；外部网页/附件强制 `<untrusted_data>` 污点隔离与 `OutboundDLP` 防泄密扫描；支持一键全局紧急停止（Kill Switch）。
5. **纯 Go 原生 OpenXML 办公交付物**：无外部依赖直接生成并通过结构/公式核验的 `.docx` 研究报告、多工作表 `.xlsx` 表格、`.pptx`、`.pdf` 与 `.csv`。
6. **Android 原生宿主与离线语音**：内置 **Sherpa-ONNX Paraformer** 端侧离线语音识别（零云端音频上传）、活跃任务按需防冻结唤醒锁、系统分享分流面板（`ACTION_SEND`）与生物识别校验。

---

## 二、国际化实机界面预览（`1200×2670` 原生高清）

| 全球热点与 AI 解读 (`Discover`) | 异步智能托付 (`Chat`) | 快捷工具箱 (`＋`) | `L3` 密码学审批单 (`S06`) |
| :---: | :---: | :---: | :---: |
| ![Discover](./docs/screenshots/01_today_hub.png) | ![Chat](./docs/screenshots/02_delegate_slim.png) | ![Toolbox](./docs/screenshots/03_delegate_toolbox.png) | ![Approval](./docs/screenshots/04_s06_approval.png) |

| 持久化任务流 (`Tasks`) | 跨时区定时追踪 | `Me` 主权与模型中心 | 记忆主权与候选审核 |
| :---: | :---: | :---: | :---: |
| ![Tasks](./docs/screenshots/05_tasks_runs.png) | ![Automations](./docs/screenshots/06_tasks_automations.png) | ![Me](./docs/screenshots/07_me_sovereignty.png) | ![Memory](./docs/screenshots/08_memory_panel.png) |

| 模型网关、BYOK 与预算 | `.DOCX` 报告核验预览 | `.XLSX` 表格核验预览 | 连接器与 `L0–L4` 策略 |
| :---: | :---: | :---: | :---: |
| ![Models](./docs/screenshots/09_models_byok_ledger.png) | ![DOCX](./docs/screenshots/10_docx_rich_preview.png) | ![XLSX](./docs/screenshots/11_xlsx_table_preview.png) | ![Connectors](./docs/screenshots/12_connectors_catalog.png) |

---

## 三、30 秒快速启动

### 1. 桌面端直接运行（macOS / Linux / Windows）
```bash
make run
# 浏览器打开 http://127.0.0.1:18765
```

### 2. 编译打包 Android 原生安装包
```bash
make apk
# 输出：dist/KairoBot_v8.0_release.apk
make install
```

### 3. 云端 Docker 多租户部署（支持桌面 + Android 远端模式 + iOS PWA）
```bash
cp .env.cloud.example .env
docker compose up -d --build
```

### 4. 运行全量竞态单测与 60 项安全/多语言验收门禁
```bash
make test
make qa-suite
python3 scripts/v7_cloud_multitenant_audit.py
```
