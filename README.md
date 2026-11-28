# DeepSeek × QQ 机器人

基于 **OneBot v11 反向 WebSocket** 接入的本地化 QQ 群聊机器人，当前主力人设为「**大肥鱼**」（接地气、爱吃瓜、嘴毒护短的熟人网友）。集成多模态识图与以图搜图、B 站视频解析与本地语音转写、SQLite 持久记忆 + 本地 ONNX 语义检索、群聊风格与群梗自学习、QQ 主页/空间查看、联网搜索、每日早报、本地语音合成与双协议端掉线自愈。

```text
QQ 客户端 (D:\QQ.exe)
  └─▶ 协议端：SnowLuma（默认） / NapCat（备用）
        └─▶ OneBot v11 反向 WS (ws://127.0.0.1:8080)
              └─▶ qqbot/bot.py（核心调度）
                    ├─▶ DeepSeek API（主对话 / 解题 / 联网搜索 / 视觉降级）
                    ├─▶ 独立视觉 API（可选，如 Gemini 3 Flash，支持自动降级与 429 冷却）
                    ├─▶ 两级以图搜图（SauceNAO + trace.moe → SerpAPI Google Lens → IQDB）
                    ├─▶ 本地能力：SQLite 记忆 + ONNX bge-small-zh 语义检索 + faster-whisper 转写
                    └─▶ 语音服务：edge-tts 或本地 GPT-SoVITS (127.0.0.1:9880)
```

---

## 目录结构

```text
deepseek/
├── start-all.bat             日常一键启动（Bot + 看门狗 + SnowLuma）；传参数 napcat 走老路径
├── start-snowluma.bat        单独切到 SnowLuma（停 NapCat → 重开 bot QQ → 起 SnowLuma）
├── stop-snowluma.bat         停 SnowLuma 并解除看门狗暂停
├── start-watchdog.bat        单独启动协议端看门狗
├── start-voice.bat           启动本地 GPT-SoVITS 语音服务（CUDA，127.0.0.1:9880）
├── bin/uv.exe                离线/代理环境下装依赖用的 uv
├── snowluma/                 默认协议端（自带 Node 24，不入库）
│   ├── launch.ps1            切到 SnowLuma 的启动脚本
│   ├── config/               onebot.json（wsClients 指向 127.0.0.1:8080）
│   └── logs/                 WebUI 一次性密码、运行日志
├── napcat/                   备用协议端 NapCat 4.18.41
│   ├── run.bat               启动 NapCat（默认指定 D:\QQ.exe）
│   ├── config/               OneBot11 配置（首次登录后生成）
│   └── cache/qrcode.png      登录二维码
├── tts/                      本地 GPT-SoVITS v2 语音推理环境（Python 3.10 + 静态 ffmpeg）
└── qqbot/                    机器人主工程
    ├── bot.py                主程序（WS 服务、路由、多模态、工具调用、日报、心跳告警）
    ├── store.py              SQLite 持久层（memory.db：消息/档案/记忆/对话/视频/风格/群梗）
    ├── semantic.py           本地 ONNX 语义检索（bge-small-zh-v1.5，补充字面召回盲区）
    ├── image_search.py       两级以图搜图（SauceNAO / trace.moe / SerpAPI Lens / IQDB）
    ├── video.py              视频链接解析、元数据/热评拉取与 faster-whisper 音频转写
    ├── dialogue_style.py     按场景学习本群接话习惯与防串味过滤
    ├── group_memes.py        群内黑话、固定句式与串子话术自动提取与匹配
    ├── persona.py            人设拼装与 {spicy} 档位渲染
    ├── mailer.py             掉线告警与二维码邮件推送（SMTP）
    ├── config.example.json   配置模板（复制为 config.json 后填写群号/白名单）
    ├── .env.example          环境变量模板（复制为 .env 后填各类 API Key）
    ├── spicy.json            串子/嘴毒力度分档模板（0–100）
    ├── style_examples.json   泛化活人接话示例库（含 B 站/斗鱼弹幕离线提炼）
    ├── glossary.json         手写群内黑话词典（高优先级）
    ├── glossary_auto.json    联网搜索自动沉淀词典（上限 200 条）
    ├── memes.db              6792 条公开梗库（由 tools/fetch_memes.py 拉取，不入库）
    ├── memory.db             SQLite 运行记忆库（自动生成，不入库）
    ├── models/               本地 ONNX 模型目录（bge-small-zh-v1.5，不入库）
    ├── stickers/             本地表情包素材目录（按情绪分子目录）
    ├── 记忆管理.bat           打开本地 WPF 记忆/群梗审核与管理桌面窗口
    ├── start.bat             单独启动 Bot
    ├── lore.json / relations.json / voicelines.json   早期角色人设档案与关系网（留档）
    └── tools/                运维、学习与自测工具集（见文末工具清单）
```

---

## 快速开始

### 1. 准备本地配置与密钥

仓库不包含 `.env`、`config.json` 和 `notify.json`。首次部署从示例文件复制：

```bash
cd D:/code/deepseek/qqbot
cp .env.example .env
cp config.example.json config.json
```

#### 配置 `qqbot/.env`

`.env` 的加载优先级**高于系统环境变量**，修改后需**重启 Bot 窗口**生效：

```env
# 必填：DeepSeek 主接口（对话、解题、联网搜索、视觉降级）
DEEPSEEK_API_KEY=sk-your-deepseek-key

# 可选：独立视觉模型接口密钥（配合 config.json 的 vision.base_url 使用，如 Google Gemini）
VISION_API_KEY=your-vision-api-key

# 可选：SauceNAO 以图搜图（二创/Pixiv/Danbooru，免费账号 100 次/天，强烈推荐）
SAUCENAO_API_KEY=your-saucenao-key

# 可选：SerpAPI Google Lens 全网以图搜图（仅在 SauceNAO 未命中时兜底，免费版 250 次/月）
SERPAPI_API_KEY=your-serpapi-key
```

#### 配置 `qqbot/config.json` 必改项

`config.json` 支持**按文件 mtime 热重载**，保存后无需重启：

| 字段 | 说明 |
| :--- | :--- |
| `trigger.groups` | 允许响应的 QQ 群号列表，如 `[123456789]`；留空 = 所有群 |
| `trigger.private_whitelist` | 允许私聊的 QQ 号列表；留空 = 不限 |
| `daily.group` | 每日定时早报发送的目标群号 |

#### 验证 DeepSeek Key

```bash
cd D:/code/deepseek/qqbot
.venv/Scripts/python.exe tools/check_api.py
```

#### （可选）拉取公开梗库

```bash
qqbot/.venv/Scripts/python.exe qqbot/tools/fetch_memes.py
```

### 2. 日常启动

- **推荐（默认 SnowLuma）**：直接双击仓库根目录的 `start-all.bat`，会依次拉起 **QQ Bot**、**Watchdog（看门狗）** 与 **SnowLuma 协议端**。
  - 若 QQ 弹出登录界面，使用 **Bot 小号**扫码登录。
  - 打开 SnowLuma WebUI `http://127.0.0.1:5099`（密码见 `snowluma/logs/webui-credentials.txt`）→ Processes 页 → 仅对 profile 为 `qqbot-client` 的那个 QQ 进程点 `load`（**切勿挂到自己主号的 QQ 进程**）。
  - 看到 `qqbot/logs/bot.log` 出现 `已连接` + `已登录账号`，即代表链路就绪。
- **备用（NapCat）**：命令行运行 `start-all.bat napcat`。首次用 NapCat 扫码登录后，运行 `qqbot/.venv/Scripts/python.exe qqbot/tools/setup_napcat.py` 注入反向 WS 地址并重启 NapCat。
- **仅重启 Bot**：直接关掉 `QQ Bot` 窗口后重开 `qqbot/start.bat` 即可，**不要碰 SnowLuma 窗口**（SnowLuma 会每 5 秒自动重连）。

---

## 核心功能详解

### 1. 人设、群聊风格学习与接梗体系

- **当前人设与攻击性分档（`persona.py` + `spicy.json`）**
  - 人设正文在 `config.json` 的 `system_prompt` 中，使用 `{spicy}` 占位符按 `persona.spicy`（0–100）动态注入对应档位文案（四档：≤20 / ≤45 / ≤70 / >70）。
  - 针对群内损友互喷设有**反击模式（retort）**；同时保留硬边界（求助、低落情绪、排查故障、查资料时收起阴阳怪气）。
  - `persona.history_scope` 用于隔离不同时期人设的对话历史（切换大版本人设时改这个字段即可避免旧语气污染）。
  - 改人设前可用 `tools/persona_ab.py` 做多场景 A/B 对照。
- **群聊接话风格学习（`dialogue_style.py` + `style_examples.json`）**
  - 自动按 6 类场景（`闲聊` / `互损` / `战报` / `吐槽` / `求助` / `低落`）归纳本群常用接话习惯，并结合泛化接话库 `style_examples.json` 注入风格参考（只借节奏不抄原话）。
  - 群友引用大肥鱼的回复并发送「`这句留着`」或「`这句对味`」，可直接把该回复收录为风格示例。
  - 支持离线从 B 站/斗鱼录播高能弹幕中学习去主播化的通用活人接话套路：
    - `tools/learn_bili_danmaku.py`（B 站弹幕 + 热评 + 可选音频时间轴对齐）
    - `tools/learn_douyu_vod.py`（斗鱼录播多页搜索 + 原版房间弹幕）
- **四层接梗体系**
  1. **近期群聊背景**：缓存每群最近消息作为当次上下文背景（过滤指令消息，避免串味）。
  2. **手写与自动词典**：`glossary.json`（手写高优）与 `glossary_auto.json`（联网搜索高相关度结果自动沉淀，上限 200 条）。
  3. **群内自学习黑话与定型文（`group_memes.py`）**：后台定期从群聊提炼黑话、外号、固定反串句式（如 `虚假的XX，真正的XX`）与接梗用法，进入「待确认」队列，可通过桌面 GUI 审核入库。
  4. **公开梗库（`memes.db`）**：6792 条公开网络梗（整理自 `dsh-memewiki`），带触发闸门防误撞，问出处时追加 `origin` 字段。

---

### 2. 持久记忆与本地语义检索

所有持久化数据存在单文件 SQLite 数据库 `qqbot/memory.db`（`store.py`），包含：

| 表名 | 作用 |
| :--- | :--- |
| `msg` / `memory_cursor` | 每群保留最近 40 条原文当重启缓冲，记录记忆提炼游标 |
| `person` | 群友档案（`uid` 主键，改名时旧昵称进 `aka`，检索新旧名均命中） |
| `memory` | 提炼的长期记忆（`person` / `event` / `meme`），内容里用 `@{uid}` 占位，渲染时自动替换成当前昵称；按 `权重 × 类型系数` 排序淘汰（梗降权，防压过人事） |
| `turn` | 会话级对话历史，重启后无缝衔接，支持按 `persona.history_scope` 隔离 |
| `video` | B 站视频 ASR 转写缓存，同一视频不重复转写 |
| `style_message` / `style_profile` | 群聊风格学习原始语料与分场景画像 |
| `group_meme` | 按群学习的黑话/句式卡片（含来源、纠错与审核状态） |

- **本地 ONNX 语义检索（`semantic.py`）**
  - 复用 `onnxruntime` + `tokenizers` + `numpy`，本地加载 `qqbot/models/bge-small-zh-v1.5`（优先量化版 `model_quantized.onnx`），向量落 SQLite 做点积检索。
  - 仅补充字面检索的盲区（同义改写、隐式情境接梗、泛问聚合）；模型缺失或异常时自动静默退回纯字面检索。
- **记忆管理方式**
  - **桌面 GUI**：双击 `qqbot/记忆管理.bat` 启动本地 WPF 界面，可视化审核待确认记忆/群梗、修改、归档或恢复。
  - **群聊指令**：支持 `查询记忆` / `更改记忆` / `删除记忆` / `恢复记忆`（详见下方指令表）。

---

### 3. 识图与以图搜图系统

识图采用**「独立旗舰视觉 API（自动降级 DeepSeek）+ 几乎全场景两段式读图 + 两级瀑布流以图搜图」**架构：

#### 模型路由与容错
- 在 `config.json` 的 `vision` 下可配置任意 OpenAI 兼容多模态接口（如 Google Gemini `gemini-3-flash-preview`、Qwen-VL、GPT-4o 等）+ `.env` 里的 `VISION_API_KEY`。
- 外部接口超时、报错或触发每日 429 配额上限（`RESOURCE_EXHAUSTED`）时，自动进入 10 分钟冷却并无缝降级到 `fallback_model`（`deepseek-v4-flash-vision-exp`）；若 DeepSeek 思考模式因推理耗尽 token 返回空正文，会自动关思考补答一次。

#### 取图与图像预处理
- **三路取图**：当前消息带图 → 引用消息里的图/动图 → 群聊向上回捞（每群缓存最近 8 条、5 分钟内的图片段，群友先发图再问「上面那张图是什么」也能取到）。
- **三级下载兜底**：消息段 `base64` → 直连 `url`（显式绕过本机代理）→ 调 OneBot `get_image` 读本地文件或新 URL。
- **针对性预处理**：
  - **动图双轨处理**：多帧 GIF / WebP 一次解码同时产出「首/中/尾 3 帧横拼图（给视觉模型看动画过程）」和「中间代表单帧（给以图搜图保原始构图）」。
  - **超长手机截图切片**：高宽比 ≥ 2.5 且高度 ≥ 1800px 时带 8% 重叠纵向切 2~3 段，防止小字被压糊。
  - **OCR 专用缩放**：竖屏高分题图压到 900px 宽，避免竖排分数读错。

#### 四条识图业务分流
| 场景 | 触发条件 | 处理链路 |
| :--- | :--- | :--- |
| **解题 / 看报错** | 命中 `VISION_TASK_RE`（怎么做/求解/报错/这题等） | 先 `ocr_image()` 纯抄题（禁 LaTeX、分数转 `a/b`）→ 切 `deepseek-v4-pro`（`temperature=0`）带最多 10 轮 `calc` 分步验算，原图与结果留档至 `logs/solve/` |
| **识人 / 问出处** | 命中 `IDENT_RE`（这是谁/都有谁/出自哪/叫什么等） | 先跑两级以图搜图：<br>• **SauceNAO / IQDB ≥85% 或 trace.moe ≥90% 高置信命中**：直接锁定角色，跳过多轮胡搜（省 3~4 倍视觉额度），并发做「单次视觉描图」+「不含画师名的干净词查官方中文名」；<br>• **未高置信命中**：独立视觉模型带原图直接调 `web_search` 核对，强制反向核验外貌、矛盾一票否决；多人合照先数清总人数按方位逐一识别 |
| **读内容 / 解释梗** | 命中 `IMG_DESC_RE`（讲了什么/什么梗/翻译一下等） | 并发跑 `read_image(detailed=True)` + 以图搜图 → 转主模型带工具详细回答 |
| **闲聊 / 吃瓜** | 其余带图消息 | 含疑问/评价词时并发跑精读 + 以图搜图，否则轻量读图 → 主模型按人设吐槽接话 |

> 视觉提取若意外失败，不会把杂乱的 Google Lens 标题单独塞给主模型盲猜，而是安全退回传原图直答。

#### 两级瀑布流以图搜图（`image_search.py`）
纯标准库实现，默认继承系统代理，同图缓存 15 分钟：
1. **第一级（免费/高额度优先）**：并发跑 **SauceNAO**（Pixiv/Danbooru/同人，~1.2s）+ **trace.moe**（番剧截图，~1.5s）→ 只要命中直接返回，**0 消耗 Google Lens 额度**。
2. **第二级（全网兜底）**：第一级均未命中时（如推特/B 站/小红书刚发的新角色同人图或非二次元图），调用 **SerpAPI Google Lens**（取前 10 条 `visual_matches` + `exact_matches` + `knowledge_graph`）；当没有公网 URL 或 QQ CDN 链接海外抓取失败时，自动经短期自动销毁图床（优先 `uguu.se` 3h，回退 `tmpfiles.org` 1h）中转。若未配 SerpAPI 或 Lens 无结果，最后用 **IQDB**（8s 超时上限）兜底。

---

### 4. 看视频（`video.py`）

针对群友分享的 B 站视频卡片/链接（含 `b23.tv` 短链）与 QQ 群直传 `.mp4` 小视频，按代价分层处理：
1. **精准取链**：解析 `text` / `json` 卡片 / `xml` / `share` / `video` 段（过滤地图定位等非视频卡片）；支持**引用任意历史视频卡片精准看片**（`QUOTE_VIDEO_LINKS`），并保留手机端两步分享的 10 分钟回捞。
2. **元数据、热评与高能弹幕**：免登录拉取 B 站标题、封面、UP 主、时长、热评与全量时间轴弹幕 XML，过滤刷屏噪音并自动定位最多 3 个弹幕高能峰值。
3. **画面抽帧 + 两段式读图**：
   - B 站视频优先拉高清封面（`COVER`）+ 跨全部雪碧图（`imgs[0..N]`）精准截取弹幕高能时刻（`MM:SS *`）与全片代表帧；QQ 群直传 `.mp4` 用 `ffmpeg` 一次下载同步抽帧；
   - 默认合成为单张 **2×2 带时间水印拼图**，走两段式 `_vision_complete()` 读画面（吃满 429 自动降级，再交回主模型带 `web_search` 吐槽）。
4. **字幕优先 + 自动语种 ASR + 长视频要点提炼**：优先拉取 B 站官方/CC 字幕（配 `BILI_SESSDATA` 可同步拿 AI 字幕）；无字幕时仅下 `dash.audio` 走本地 `faster-whisper`（自动语种检测，不再把日/英视频听成中文乱码，按 30 秒打 `[MM:SS]` 时间戳，缓存于 `memory.db` 的 `video` 表）。超 1600 字的长视频转写先压缩成保留时间点与数字的全片要点，防截断丢中段。

---

### 5. 内置工具（`TOOLS_SPEC`）

对话模型可在主循环中自主调用以下 8 个工具（`tools.enable` 控制）：

| 工具名 | 功能说明 |
| :--- | :--- |
| `get_time` | 获取精确日期、星期与时间（开启 `schedule.enable` 时时间已注入 system，自动隐藏该工具） |
| `roll` | 掷骰子、随机数、从候选名单抽人 |
| `calc` | 安全 AST 算式求值（非 `eval`）与一元等式数值求解 + 代回验算 |
| `group_info` | 查当前群名称、人数、群主 |
| `qq_profile` | 查自己或群友的 QQ 主页资料（昵称、个性签名、Q 龄、等级、群头衔），并并发拉取 640px 高清头像做视觉识别 + 以图搜图（缓存 5 分钟） |
| `qq_qzone` | 查看公开或对 Bot 有权限的 QQ 空间最近说说（最多 5 条）及最新一条配图识别（带缓存与防频控冷却） |
| `web_search` | 调用 DeepSeek 官方 Search API（带 `rerank_score` 相关度过滤、空头支票/敷衍事后补搜、过短自动扩写与高相关度词条自动沉淀） |
| `video_info` | 查视频标题、UP 主、时长、播放量与热评 |

---

### 6. 拟人化细节、日报与群聊指令

- **群聊拟人化机制**：支持喊名字触发（`trigger.names`）、引用回复展开原文与图片、拍一拍固定短回复（可关）、七档作息时段注入（`schedule.enable`）、攒够 N 条消息主动插话（`chime`，默认关闭）、回复用 `[[拆]]` 拆成最多 2 条带随机停顿发送（`split`）、以及本地表情包三层频率控制（`sticker`，当前默认关闭）。
- **每日早报（`daily`）**：每天定时（默认 `08:30`）或随时 `@大肥鱼 日报` 并发搜索前一天 AI/科技/综合要闻整理成纯文本早报，同日内存缓存不重复搜。
- **群聊指令菜单**（`@大肥鱼` 不说话或发 `帮助` / `/help` 显示）：

| 指令 | 说明 |
| :--- | :--- |
| `帮助` / `菜单` / `/help` | 查看指令列表 |
| `日报` / `早报` / `/日报` | 获取昨天 AI 与科技早报 |
| `总结` / `捋一下` | 概括最近 30 条群聊 |
| `重置` / `/reset` | 清空当前会话上下文（含数据库 `turn` 记录） |
| `查 昵称` / `查：昵称` | 查询群友档案卡与个人专属记忆（支持模糊匹配与曾用名） |
| `说 文字` / `语音 文字` | 语音播报指定文字（上限 60 字） |
| `查询记忆 [页码\|归档\|待确认]` | 分页查看本群生效/归档/待确认记忆 |
| `更改记忆 序号 新内容` | 修改刚查到的某条记忆 |
| `删除记忆 序号` | 删除刚查到的某条记忆 |
| `恢复记忆 记忆ID` | 将归档或待确认记忆恢复生效 |
| `状态` / `/status`（仅私聊） | 查看当前生效配置 |

---

### 7. 语音合成（edge-tts / 本地 GPT-SoVITS）

- `@大肥鱼 说 某某话` 触发语音下发，协议端内置 FFmpeg/SILK 转码（Python 侧无需自编 SILK）。
- `voice.engine` 支持三档：`edge`（微软在线，默认，免显存）、`local`（本地 GPT-SoVITS）、`auto`（先本地，未启动时自动回退 edge-tts）。
- 启动本地语音：双击 `start-voice.bat`（监听 `127.0.0.1:9880`，RTX 4070 约占 1.7GB 显存，加载耗时 ~60s）。
- **本地 GPT-SoVITS 环境搭建避坑速查**：
  - 必须使用 **Python 3.10**（`numba==0.56.4` 的 `llvmlite` 不支持 3.11+）；
  - 锁定 `transformers==4.44.2`（避免 5.x 强依赖 PyTorch ≥ 2.6）；
  - `G_164.pth` 等训练 checkpoint 需拼入 `config.json` 转为 `{"weight", "config", "info"}` 推理格式；
  - `FFMPEG_BIN` 必须传 Windows 绝对路径（`tts/bin/ffmpeg.exe`），不能依赖 Git Bash 的 POSIX `PATH`。

---

## 协议端与掉线自愈

### SnowLuma（默认） vs NapCat（备用）

- **为什么默认切到 SnowLuma**：实测 NapCat 存在登录后约 2 小时被周期性 `KickedOffLine` 的问题；SnowLuma 使用独立 QQ profile（`D:\qqbot-client\profile`）连续运行 17~23+ 小时零断连。
- **注意**：两者不能同时挂同一个 QQ 号；`start-snowluma.bat` 不要重复双击（重挂只需在 WebUI 里点 `load`）。

### 三层掉线保险

1. **看门狗自动重启（`tools/watchdog.py`）**：
   - 监控 `bot.py` 每 20 秒写入的 `qqbot/logs/heartbeat.json`，`watchdog.backend: "auto"` 按端口自动识别协议端（5099 = SnowLuma，6099 = NapCat）。
   - **SnowLuma 重启流程**：确认 node 存活 → 按命令行含 `qqbot-client` 精准杀掉 Bot QQ（**绝不碰主号 QQ**）→ 用同 profile 重开 QQ → 调 WebUI API 按 PID 精确 `load`（故意关闭 `hookAutoLoad` 防误挂主号）。
   - **风控/扫码停手保护**：若重启后检测到需要人工扫码或短信验证码，立即停止循环重启（防冲掉待扫二维码），写 `logs/NEEDS_LOGIN.txt` 并发邮件通知，直到心跳转在线。
   - 手动维护时新建空文件 `qqbot/logs/watchdog.pause` 可临时暂停看门狗。
2. **手机远程扫码邮件（`mailer.py` + `tools/set_mail.py`）**：
   - 运行 `qqbot/.venv/Scripts/python.exe qqbot/tools/set_mail.py` 配置 SMTP 邮箱与授权码（写入 `qqbot/notify.json`，不入库）。
   - NapCat 掉线出二维码时直接把二维码图片嵌进邮件正文并作为附件发送，手机存图扫一扫即可远程恢复。
3. **Bot 底层兜底断线告警（`alert`）**：
   - `bot.py` 独立盯住 WS 连接状态，与协议端无关：超出启动宽限（180s）后断线超过 `offline_after`（300s）发一封提醒邮件，冷却期内（3600s）不重复骚扰。

---

## 配置速查（`qqbot/config.json`）

| 配置项 | 默认/常用值 | 说明 |
| :--- | :--- | :--- |
| `model` / `thinking` | `deepseek-flash` / `false` | 主对话模型；V4 聊天务必关 `thinking` 防吐长推理 |
| `max_history_turns` | `16` | 单会话上下文保留轮数（落库 `turn` 表） |
| `persona.spicy` / `history_scope` | `85` / `dafeiyu-v3` | 串子/嘴毒档位（0–100）；人设历史隔离命名空间 |
| `trigger.mode` / `names` / `prefixes` | `mention` / `["大肥鱼",...]` / `["/ds"]` | 群聊触发模式、喊名触发词、命令前缀 |
| `vision.base_url` / `model` / `fallback_model` | Gemini 等 / `deepseek-v4-flash-vision-exp` | 独立视觉端点与自动降级模型 |
| `vision.two_stage` / `max_images` | `true` / `2` | 两段式读图开关；单次最多处理张数 |
| `vision.solve_model` / `solve_temperature` | `deepseek-v4-pro` / `0` | 看图解题专用模型与零温度 |
| `vision.reverse_search` | `iqdb_fallback` / `lens_fallback` / `serpapi_upload_fallback` | 两级以图搜图开关、相似度阈值与超时控制 |
| `memory.enable` / `mine_every` / `inject` | `true` / `20` / `6` | 持久记忆提炼周期与每次注入上限 |
| `memory.semantic` | `onnx` / `bge-small-zh-v1.5` | 本地 ONNX 语义检索模型路径与最低分数阈值 |
| `style.public_examples` / `learn_group` | `true` / `true` | 泛化接话库与本群风格自学习开关 |
| `meme.enable` / `context_usage` | `true` / `true` | 公开梗库与语境隐式接梗开关 |
| `qzone.enable` / `max_posts` / `look_images` | `true` / `5` / `true` | QQ 空间查看、说说条数与配图识别 |
| `video.enable` / `proactive` / `asr` | `true` / `true` / `small+cpu+int8` | B 站视频解析、主动吐槽与本地 ASR |
| `search.enable` / `expand_below` | `true` / `45` | DeepSeek 联网搜索与结果过短自动扩写阈值 |
| `sticker.enable` | `false` | 本地表情包发送总开关（关闭后自动剥离 `[[em:]]` 标记） |
| `chime.enable` / `every` / `cooldown` | `false` / `10` / `180` | 群聊冷场/活跃自动插话 |
| `split.enable` / `max_parts` | `true` / `2` | 回复拆成多条发送与随机停顿 |
| `voice.enable` / `engine` / `max_chars` | `true` / `edge` / `60` | 语音播报开关、引擎选择与字数上限 |
| `watchdog` / `alert` | `auto` / `offline_after: 300` | 看门狗双后端自愈与 Bot 底层断线邮件告警 |

---

## 运维与测试工具清单（`qqbot/tools/`）

所有脚本均使用 `qqbot/.venv/Scripts/python.exe` 运行：

| 工具 | 用途 |
| :--- | :--- |
| `tools/selftest.py` | 模拟协议端反连 `bot.py`，测试私聊/群聊 `@`/喊名/拍一拍/引用/三种取图路径（`url`/`b64`/`file`）/日报 |
| `tools/check_api.py` | 验证 `DEEPSEEK_API_KEY` 与模型可用性 |
| `tools/watchdog.py` | 协议端看门狗（支持 SnowLuma 与 NapCat 双后端） |
| `tools/set_mail.py` | 交互式配置掉线通知 SMTP 邮箱（支持 `--test` / `--show`） |
| `tools/setup_napcat.py` | 向 NapCat 注入反向 WS 配置（原配置自动留 `.bak`） |
| `tools/set_napcat_password.py` | 将 Bot 号密码转 MD5 写入 `napcat/run.bat`（明文不落盘） |
| `tools/qr_big.py` | 放大 NapCat 二维码便于手机扫码 |
| `tools/persona_ab.py` | 线上人设 vs 候选人设的多场景 A/B 对照测试 |
| `tools/search_probe.py` | 不碰真实网络，测量当前人设的联网搜索触发倾向 |
| `tools/solve_probe.py` | 端到端离线复盘/回归测试「看图解题」链路 |
| `tools/fetch_memes.py` | 下载 17MB 公开梗库到 `qqbot/memes.db` |
| `tools/meme_probe.py` | 离线整理群梗并检验模型理解效果 |
| `tools/learn_bili_danmaku.py` | 从 B 站录播/高能切片的弹幕、热评与语音中离线学习活人接话套路 |
| `tools/learn_douyu_vod.py` | 从斗鱼录播多页搜索与房间弹幕中离线学习活人接话套路 |
| `tools/memory_editor.ps1` / `.py` | 本地 WPF 记忆与群梗管理窗口（双击 `qqbot/记忆管理.bat` 启动） |
| `tools/memory_review.py` | 命令行查询与恢复长期记忆 |
| `tools/import_stickers.py` | 视觉自动分类并裁剪 `qqbot/inbox/` 里的表情包导入 `stickers/` |
| `tools/graph.py` | 将 `relations.json` 渲染为自包含 SVG 关系图 `relations.html` |

常用自检示例（Bot 启动后）：

```bash
cd D:/code/deepseek/qqbot
# 私聊 / 群聊基础连通性
.venv/Scripts/python.exe tools/selftest.py
.venv/Scripts/python.exe tools/selftest.py --group 123456789 --no-at --text "大肥鱼你觉得呢"

# 测试看图（url / b64 / file 三种模式）与引用回复
.venv/Scripts/python.exe tools/selftest.py --group 123456789 --text "这是谁" --image test.jpg --image-mode url
.venv/Scripts/python.exe tools/selftest.py --group 123456789 --reply --text "很有理解"
```

---

## 已知坑与死规矩

### 修改 `.bat` 文件的三条死规矩
1. **必须是 CRLF 换行**：LF 会导致 cmd 解析多行 `if (...)` 块错乱、脚本半途退出。
2. **必须纯 ASCII（连中文注释都不能写）**：即便写了 `chcp 65001`，cmd 读取 UTF-8 多字节字符仍会解析错位，导致后续 `set` 变量失效。
3. **延时别用 `timeout`**：Git Bash 带的 GNU `timeout` 不认 `/t`，重定向时 Windows `timeout.exe` 也会报错退出。统一用：
   ```bat
   "%SystemRoot%\System32\ping.exe" -n 16 127.0.0.1 >nul
   ```

### 账号与运行注意事项
- **绝对不要登录主号**：协议端会顶掉正在用的官方 QQ 客户端，且高频群消息有风控风险；务必使用独立小号与独立 profile。
- **群聊保持 `mention` 触发**：切勿在活跃大群把 `trigger.mode` 设为 `all`，刷屏极易触发风控。
- **同一个反向 WS 端口（`8080`）不要同时起两个 Bot 实例**，会互相顶掉连接。
- **隐私提醒**：`memory.db` 会保存近期消息缓冲与提炼的群友记忆；Google Lens 临时图床中转（`serpapi_upload_fallback`）会在 SauceNAO 未命中时将图片上传至 1~3 小时自动销毁的公共临时图床，若群内常发隐私照片可在 `config.json` 中将其设为 `false`。
