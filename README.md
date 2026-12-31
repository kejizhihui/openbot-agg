# OpenBot · Telegram 多群聚合转发工具

把一个或多个 Telegram 群 / 频道的消息，自动聚合转发到你自己的频道或群。
自带网页控制台、批量下载、群管理、去重清理、公网穿透，单体 Docker 部署，免费开源。

> 交流频道：<https://t.me/openbot_agg> ｜ 交流群：<https://t.me/openbot_agg_chat>

---

## 这是什么

如果你手上有一堆 Telegram 群，想把里面的**消息、文件、图片、视频**集中到一个自己的频道里，常规做法是手动转发或者装一堆脚本。这个项目把这件事做成了一套能长期挂着跑的服务：

- 源群 → 目标频道，**规则化自动转发**（多源、关键词、正则、媒体类型、去重、限速）
- 群里的文件**批量下载到本地**，断点续传、失败重试、FloodWait 自动等待
- 群里做**自动管理**：关键词删帖、防刷屏、封禁、批量删历史、按文件查重清理
- 所有操作都有**网页控制台**，手机也能开；一条命令给公网地址
- 插件热重载，加功能不用重启容器

它不是"加群机器人"，不提供加群、拉人、涨粉、刷量这类功能。

---

## 功能一览

| 分类 | 能力 | 说明 |
|---|---|---|
| 聚合转发 | 多源 → 单目标 | 一个配置对应一组「源群 → 目标频道」 |
| | 规则筛选 | 关键词黑白名单、正则替换、媒体类型过滤、消息长度过滤 |
| | 去重 | 同一内容重复出现只发一次，防刷屏 |
| | 限速 | 按分钟控制转发条数，避免触发 Telegram 风控 |
| | 定时 | 按时间窗转发，错峰发布 |
| 批量下载 | 群 / 频道 / 收藏夹 | `/dl` 一次性下载，支持 `latest:N`、`from:` / `to:` 时间范围 |
| | 断点续传 | 进程重启后从断点继续，不重下 |
| | 风控自适应 | 遇到 FloodWait 自动等待，不硬刚 |
| | 并发闸门 | 全局并发可控，避免把连接池打满导致假死 |
| 群管理 | 关键词删帖 | 命中即删，可配白名单 |
| | 防刷屏 | 短时间多条自动禁言 |
| | 成员操作 | `/ban` `/unban` `/delall` |
| | 查重清理 | `/dedup` 按文件去重，删旧留新，分批 + 休息防风控 |
| 运维 | 网页控制台 | 单端口 7777，多面板 |
| | 公网穿透 | `/clweb` 直接给出可访问地址 |
| | 项目体检 | `/health` 七段自检（运行/网络/插件/空间/库/数据/垃圾） |
| | 插件热重载 | `/reload_plugins`、`/add_plugin` 60 秒热装 |
| 扩展 | AI 桥接 | `/ai` 自然语言控制，可选接多模型 |

---

## 快速开始

### 前置条件

- 一台 Linux / NAS / 迷你主机，装好 Docker（20.10+）
- 能访问 Telegram 的网络（中国大陆需要代理）
- 三样凭据：`BOT_TOKEN`、`API_ID`、`API_HASH`

### 1. 拿凭据

| 凭据 | 从哪拿 |
|---|---|
| `BOT_TOKEN` | Telegram 私聊 [@BotFather](https://t.me/BotFather)，`/newbot` 建一个，拿到 `123456:ABC...` |
| `API_ID` / `API_HASH` | <https://my.telegram.org> → API development tools，新建一个应用 |
| `ADMIN_ID` | 私聊 [@userinfobot](https://t.me/userinfobot) 拿自己的数字 ID |

> `API_ID` / `API_HASH` 是**用户账号**（MTProto）用的，`BOT_TOKEN` 是**机器人**用的。两者都要填，缺一个就有半边功能不能用。

### 2. 首次配置（浏览器 `/setup` 向导）

`beta.2.43` 起**不再用 `.env` 下发配置**，全部配置落到 `data/config/openbot.json`。首次启动后打开：

```
http://<宿主机IP>:7777/setup
```

三步向导：

1. **设访问口令**（`WEB_AUTH_TOKEN`，之后进 `/settings` 改配置要登录）
2. **填 Telegram 凭据**：`BOT_TOKEN`（[@BotFather](https://t.me/BotFather)）、`API_ID` / `API_HASH`（<https://my.telegram.org>）、`ADMIN_ID`（[@userinfobot](https://t.me/userinfobot)）
3. **填代理**（可选）：填你自己的 Clash/mihomo 地址，容器内写 `http://openbot-clash:7897`

必填项没填完会停在 SETUP 状态、不连 bot；保存后服务自动重启加载配置。配置每次保存都在 `data/config/` 留快照（保留 10 份），改坏了可以直接回滚。

> 老部署的 `.env` 会在首次启动时被一次性导入，导入后可以删掉；镜像不再读取 `.env`。

### 3. 起容器

**重点：状态目录必须一个一个挂，不要把整个 `/app` 挂进去。**
挂整个 `/app` 会让镜像里的代码被宿主目录覆盖，升级镜像等于没升级，还会丢登录态。

`docker compose`（推荐，仓库里带 `compose.yaml`）：

```bash
docker compose up -d
docker compose logs -f --tail=50
```

或者等价的手写 `docker run`：

```bash
docker network create openbot-net 2>/dev/null || true

docker run -d --name openbot-bot \
  --network openbot-net \
  --restart unless-stopped \
  -p 7777:7777 \
  -e TZ=Asia/Shanghai \
  -v ~/openbot/bot/sessions:/app/sessions \
  -v ~/openbot/bot/data:/app/data \
  -v ~/openbot/bot/download:/app/download \
  -v ~/openbot/bot/logs:/app/logs \
  -v ~/openbot/bot/tmp_plugins:/app/tmp_plugins \
  -v ~/openbot/bot/ai_memory:/app/ai_memory \
  -v ~/openbot/bot/feed_box:/app/feed_box \
  kejizhihui/openbot-bot:beta.2.43
```

> 版本对照：Docker Hub 已发布到 `beta.2.43`，本仓库代码与镜像同版本。相对 `beta.2.38` 的主要变化：配置从 `.env` 迁到 `data/config/openbot.json` + `/setup` 三步向导、`/mtlogin` 四页签网页登录、下载三层块数模型（最多块天花板／开局使用块／实时现用块）+ 按任务「忽略撞墙」+ 单块限速 + 全局串行队列与断点续传、`/xzrw` 承载全部下载参数、转发参数迁 `/qwjcxsm`、新增「数据与插件」页（投喂箱／知识库／临时插件整包下载与上传替换）。

七个挂载分别是干什么的（配置不在挂载里，在 `data/` 下的 `config/openbot.json`）：

| 挂载 | 作用 | 丢了会怎样 |
|---|---|---|
| `sessions/` | MTProto 登录态 | 要重新收验证码登录 |
| `data/` | 数据库（任务、规则、群信息） | 任务和规则全丢 |
| `download/` | 下载下来的文件 | 文件全丢（库里还留着记录） |
| `logs/` | 运行日志 | 排障没材料 |
| `tmp_plugins/` | 运行时热装插件 | 插件全丢 |
| `ai_memory/` | AI 记忆 | AI 上下文全丢 |
| `feed_box/` | 投喂记录 | 记录全丢 |

### 4. 首次登录（MTProto）

机器人 token 起来就能收发，但**读群、下载、转发**这些走用户账号，需要登录一次：

两条路都可以：

- **网页**：`http://<宿主机IP>:7777/mtlogin`，四个页签——扫码登录（`tg://login?token` 深链）／验证码登录（手机号 11 位自动补 `+86`）／会话导入导出／当前登录状态
- **bot 私聊**：发 `/mtlogin` 按提示走（手机号带国际区号、验证码、两步验证密码）

登录成功后 `sessions/` 里会生成 session 文件，**这个文件等于你的账号钥匙，别外传、别提交到 git**。

### 5. 自检

```
/ping      # 看响应
/id        # 看当前会话 ID
/health    # 七段体检
```

`/health` 会逐段报：进程、网络、插件、磁盘、数据库、数据一致性、垃圾文件。红了哪段就先修哪段。

---

## 命令总表

发 `/help` 看全部，发 `/help 命令名` 看单条。下面是完整清单。

### 基础

| 命令 | 作用 |
|---|---|
| `/start` | 启动 / 欢迎页 |
| `/ping` | 测响应速度 |
| `/id` | 查看当前会话 ID；`/id 链接` 解析某个群/频道的详情 |
| `/help` | 全部命令帮助 |
| `/help plugins` | 插件映射表 + 加载失败名单 |
| `/help <命令>` | 单查一条命令 |
| `/cmds` | 网页版命令手册（`/7777/cmds`） |

### 聚合转发

| 命令 | 作用 |
|---|---|
| `/setgroup` | 设置审稿群（sg）/ 发布频道（fs），管理员可用 |

自动转发规则在网页 `/7777/ztzf` 里配：选源群、选目标频道、填关键词/正则/媒体类型/条数/间隔，保存即生效。

### 下载

| 命令 | 作用 |
|---|---|
| `/dl 链接 [筛选] [video\|photo]` | 新建群/频道下载任务，一次性下完 |
| `/dl me [筛选]` | 下载收藏夹全部文件 |
| `/dl 链接 latest:100 视频` | 最新 100 条里匹配「视频」的 |
| `/dl 链接 from:2024-01-01 to:2024-06-30` | 按时间范围下载 |

### 任务管理

| 命令 | 作用 |
|---|---|
| `/dls` | 列出全部下载任务，带编号 |
| `/dls #3` | 看任务 #3 详情（文件列表、速度、剩余时间） |
| `/dl_stop #3` | 暂停任务（重启后仍保持暂停） |
| `/dl_continue #3` | 恢复任务，从断点继续 |
| `/dl_no #3` | 取消并删除任务记录 |
| `/dl_clear` | 清理已完成/已取消的任务记录 |

### 群管理

| 命令 | 作用 |
|---|---|
| `/gm` | 群管理配置（网页 `/7777/qungl`） |
| `/gm status` | 查看群管理状态 |
| `/gm on\|off [群ID]` | 启用 / 停用某群的自动管理 |
| `/gm mode all\|wl\|admin [群ID]` | 切换发言权限模式 |
| `/groupinfo` | 群深度信息（群里=当前群，私聊=列出已管理群） |
| `/ban 用户ID [群ID]` | 封禁 |
| `/unban 用户ID [群ID]` | 解封 |
| `/delall 用户ID [群ID]` | 删除该成员在群内全部历史消息 |
| `/dedup 群ID或链接` | 按文件查重清理，删旧留新，分批 + 休息防风控 |

### 管理员 / 插件 / 运维

| 命令 | 作用 |
|---|---|
| `/admins` | 查看管理团队及权限等级 |
| `/add_admin` | 添加普通管理员（超管可用） |
| `/remove_admin` | 移除普通管理员（超管可用） |
| `/czbot` | 重置 bot 全部配置（验证码二次确认，仅超管） |
| `/add_plugin` | 进入热装模式，60 秒内发 `.py` 即可上线 |
| `/reload_plugins` | 强制刷新插件目录，同步代码改动 |
| `/del_plugin` | 卸载自定义插件（仅 `features/custom/` 下的） |
| `/health` | 项目体检七段 |
| `/health /app/download` | 只查该路径所在磁盘 |
| `/clweb` | 查看公网地址与全部入口 |
| `/clweb cz` | 重置隧道，换新域名（1–2 分钟） |
| `/mtlogin` | 用户账号登录 |

### AI（可选）

| 命令 | 作用 |
|---|---|
| `/ai` | 用自然语言控制 bot |
| `/aimodel` | 切换 AI 主模型（立即生效） |
| `/aimodels` | 列出已配置模型与当前主模型 |

---

## 网页控制台

统一在 **7777** 端口，一个容器一个端口：

| 路径 | 面板 | 作用 |
|---|---|---|
| `/` | 首页 | 总览、入口 |
| `/qwjcxsm` | 群文件查询 | 浏览群里的文件 |
| `/xzrw` | 下载任务 | 看进度、暂停、恢复、取消 |
| `/tgzf` | 推广转发 | 选消息批量转发 |
| `/ztzf` | 自动推广转发 | 配「源群 → 目标频道」规则 |
| `/qungl` | 群管理 | 关键词、防刷屏、权限矩阵 |
| `/admin` | 权限管理 | 管理员、命令权限 |
| `/cmds` | 命令手册 | 所有命令的用途/语法/示例 |

外网访问用 `/clweb` 拿地址，按提示拼路径即可。

> 安全提醒：7777 默认**没有登录页**。放到公网前请自己加一层（反向代理 + Basic Auth、只在内网、或用隧道容器自带的分发）。不要裸奔在公网。

---

## 目录结构

```
app/
├── main.py                 # 入口
├── bootstrap/              # 启动、加载、迁移
├── core/                   # 系统层：web、数据库、下载引擎、限流、插件扫描、权限
├── features/               # 插件层：一个目录一个功能，只依赖 core
│   ├── basic/              # /start /ping /id
│   ├── autopost/           # 自动转发
│   ├── gfiles/             # 群文件、收藏转发、推广
│   ├── downloader/         # /dl 下载
│   ├── task_mgr/           # 任务管理
│   ├── gm/                 # 群管理
│   ├── admin/              # 管理员
│   ├── plugin_mgr/         # 插件热重载
│   ├── health/             # 体检
│   ├── tunnel/             # 公网穿透
│   ├── mtproto/            # 用户账号登录
│   ├── devverify/          # AI 桥接（可选）
│   └── custom/             # 你自己热装的插件落这里
├── sessions/               # 登录态（挂载）
├── data/                   # 数据库（挂载）
└── download/               # 下载文件（挂载）
```

设计原则：**core 是操作系统，features 是应用**。插件之间不许互相 import，只能通过 core 提供的接口协作；坏一个插件不影响别的。

---

## 关键配置

完整清单见 `.env.example`（168 行，每项都带注释和默认值）。最常调的几项：

| 键 | 默认 | 说明 |
|---|---|---|
| `WEB_ENABLED` | true | 关掉就纯命令行跑，启动更快 |
| `PROXY` | 空 | 国内必填，如 `http://openbot-clash:7897` |
| `DL_MAX_CONCURRENT` | 6 | 全局同时下载文件数 |
| `CLIENT_CONCURRENCY` | 6 | Telegram 客户端并发闸门，调大更快但容易 FloodWait |
| `DL_BATCH_SIZE` | 50 | 海量文件分批调度，防内存爆 |
| `DL_NETWORK_MAX_WAIT` | 600 | 断网最多等多久（秒）后转待下载 |
| `DL_FILE_NET_RETRY` | 8 | 单文件网络错误重试上限 |
| `ADMIN_ID` | 必填 | 超管 ID，可逗号分隔多个 |

---

## 常见问题

**Q：容器起来了但 bot 不回消息？**
先看 `docker logs openbot-bot --tail=100`。`BOT_TOKEN` 填错 / 被 BotFather revoke 是最常见的；其次是代理不通。

**Q：`/dl` 一直转圈或秒失败？**
八成是 MTProto 没登录。发 `/mtlogin` 走一遍。`/health` 第 2 段会直接告诉你网络和登录状态。

**Q：转发几条就 FloodWait？**
Telegram 对转发有硬限制（单账号约每分钟 20–30 条量级）。把转发间隔调大、并发调小；`/health` 里能看到等待次数。别硬刚，硬刚会触发更长的封禁。

**Q：升级镜像后配置 / 登录全丢了？**
你把整个 `/app` 挂了。改成八个目录分开挂，见上面的表。

**Q：`download/` 占满磁盘？**
`/health` 第 4 段会给磁盘占用；下载目录和容器内部都有预算保护。清旧文件前先用 `/dl_clear` 清任务记录，避免库和文件对不上。

**Q：网页打不开 / 打开是登录页？**
在容器里测更准：`docker exec openbot-bot curl -s -o /dev/null -w '%{http_code}' --noproxy '*' http://127.0.0.1:7777/`。在宿主上测可能被 302 到别的服务。

**Q：想加自己的命令？**
在 `features/custom/` 下放 `plugin.py` + `help.txt`，`/reload_plugins` 就生效；模板照 `features/health/` 抄。

---

## 和同类项目比

| | OpenBot | TelegramForwarder | telegram_media_downloader |
|---|---|---|---|
| 定位 | 多群聚合转发 + 下载 + 群管 | 多源转发 + AI/RSS | 纯媒体下载 |
| 网页控制台 | 有，8 个面板 | 无（配置文件） | 有（Flood 页面） |
| 批量下载 | 有，断点续传 + 风控自适应 | 无 | 有 |
| 群管理 | 有，封禁 / 删历史 / 查重清理 | 无 | 无 |
| 插件热重载 | 有 | 无 | 无 |
| 公网穿透 | 内置一条命令 | 需自己配 | 需自己配 |
| License | MIT | GPL-3.0 | Apache-2.0 |

各取所需：只要下载，`telegram_media_downloader` 更轻；只要转发加 AI/RSS，`TelegramForwarder` 更全；要转发 + 下载 + 群管 + 网页运维放在一套里长期挂着跑，用这个。

---

## 更新与交流

- 频道（版本更新、部署踩坑）：<https://t.me/openbot_agg>
- 交流群（提问、反馈）：<https://t.me/openbot_agg_chat>
- Issue：直接在本仓库开，贴 `docker logs` 和 `/health` 输出，比描述一百句有用

## 代部署 / 赞助

- **代部署**：150 元 / 次。远程把你机器上的 Docker、代理、`.env`、登录态、反代一次配通，跑通 `/ping` `/id` `/health` 再交付。
- **赞助位**：100 元 / 月 / 位，放在频道置顶和 README 的赞助区。只接正常产品，不接灰产。
- **本体免费**：代码就是全部，自己部署不要钱，也不用授权。

---

## 免责声明

- 本项目只做**内容搬运与整理**，不提供加群、拉人、涨粉、刷量能力。
- 请只处理**你有权处理的内容**（自己的群、公开频道、已获授权的内容）。转载他人内容前先确认版权与对方规则。
- 使用前请自行确认所在地区法律和 Telegram 服务条款。因使用本项目产生的封号、数据丢失、法律风险由使用者自负。
- 项目按 MIT 协议「按原样」提供，不承诺适用性与无缺陷。

## License

MIT，见 [LICENSE](LICENSE)。
