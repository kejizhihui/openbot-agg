# OpenBot 主镜像（红线流程：FROM 上一版 + COPY 干净 app，全程离线可 build）
#
# 【版本号不再写死在本文件里】
#   BASE_TAG = 本次构建的基础镜像（= 上一版实跑版本）
#   VERSION  = 本次要打出来的版本
#   统一走 脚本\OpenBot运维.ps1 build：脚本把这两个参数传进来；构建成功后自动把 BASE_TAG
#   推到刚打出的 VERSION、VERSION 自动 +1（1.93 → 1.94），所以本文件不会再落后于实跑版本。
#   手工 docker build 不传参数时用下面默认值（2026-12-12 16:50 已对齐线上）：
#   BASE_TAG=beta.2.06 → VERSION=beta.2.07，等价于「从 2.06 打 2.07」。改版时记得同步推进这两个默认值。
#
# 【历史修复记录 1.78 ~ 1.81，保留备查；1.82 ~ 1.92 见 版本变更.md / feed_box 投喂箱】
# beta.1.78（2026-12-01）：
#   FIX-A 磁盘满/权限类 OSError 不再被 is_network_error 误判成断网（download_engine.py）
#   FIX-B 下载写盘前增加磁盘空间预检（file_size*1.2 + 200MB），不足直接报错不写盘
#   FIX-C devverify 13 处裸 sqlite3.connect 补 timeout=30，避免 database is locked 被静默吞
# beta.1.79（2026-12-01）：
#   FIX-D 群管"仅管理员发言/白名单发言"NameError 哑弹修复（gm_manager.py，两通道各自把 text/executor/reply_by 提前赋值；防重检查提前到权限判断之前）
#   FIX-E 轮询强制重建加互斥锁 + 最多 3 次重试 + 成功后刷新心跳（client_manager.py）
#   FIX-F journal_mode=WAL 只在首次连接时设置，避免高频建连抢库锁（database.py）
#   FIX-G 删除 promote_engine.py 里读了不用的死变量（PROMOTE_SEND_INTERVAL / PROMOTE_FETCH_BATCH）
# beta.1.80（2026-12-01）：
#   FIX-H-01 AI 读文件补 realpath 守卫，堵住 /app/../../etc 穿越（ai_tools.py，写侧已有 path_guard，读侧补齐）
#   FIX-H-02 去重热路径连接收口到 finally + 异常留痕（database.py：is_media_downloaded / update_task_document_id / set_system_status / query_db）
# beta.1.81（2026-12-02）：
#   FIX-I-01 群统计并发 12→4 + 每组间隔 0.4s + get_messages 捕获 FloodWait 退避重试（core/web_bridge.py）
#   FIX-I-02 drain 钩子整体 120s 超时，单钩子卡死不再拖垮整条请求消费链（core/context.py）
#   FIX-I-03 /clweb 按隧道真实状态回话：ok/starting/rate_limited/down，不再一律"启动中"（features/tunnel/plugin.py）
# 2026-12-07：1.92 已摊平为单层镜像 beta.1.92-flat（层数 247→1），基线改指向它，
# 否则下一版又会从 70 层的老镜像继续叠层。仅有群晖上有这个 tag。
# beta.1.97（2026-12-08）/czbot 重置重构（实测过旧版会半瘫）：
#   FIX-CZ-1 补 .env.example 空白模板进镜像（.dockerignore 已放行，构建脚本需保留）
#   FIX-CZ-2 .env 备份改写到挂载目录 data/env.bak（原来写在容器层，重启即丢）
#   FIX-CZ-3 重置改两段式：命令只落标记 → os.execv 原地重启 → 启动时无连接状态下删库
#   FIX-CZ-4 删除清单改为 data/*.db 全量（补上 system_status.db），不再漏表
# beta.1.98（2026-12-08）全新登录后实体缓存预热：
#   FIX-ENT-1 /mtlogin 登录成功后后台拉一次 get_dialogs，把群/用户实体缓存灌进新会话
#   FIX-ENT-2 devverify 解析实体失败时兜底拉对话列表再重试（原来直接退回裸 id 报 Could not find entity）
# beta.1.95（2026-12-08）命令语义合并（老命令全部保留为兼容别名，38 条不删）：
#   MERGE-A /dl 支持类型词 video|photo（可与 latest/from/to/min_id/max_id 组合）；
#           /dl_video /dl_photo 退役为别名，内部转调 /dl
#   MERGE-B /status 并入 /health：/health <路径> 只查该目录磁盘，/status 退役为别名
#   MERGE-C /plugins 并入 /help plugins（多带加载失败名单）；/help <命令> 支持单查一条
ARG BASE_TAG=beta.2.10
FROM kejizhihui/openbot-bot:${BASE_TAG}

ARG VERSION=beta.2.11

# 维护者信息（version 取自构建参数，不再手改）
LABEL maintainer="OpenBot Maintainer"
LABEL version="${VERSION}"
LABEL note="构建细节见 版本变更.md / feed_box 投喂箱"
LABEL description="OpenBot - Telegram 插件化下载机器人（Bot API + MTProto + Web查看器 + 内置mihomo代理）"

# 复制项目代码（含 bin/mihomo-linux 内置代理；.dockerignore 已排除 .env/logs/sessions/download/*.db/feed_box/ai_memory/config/_非镜像/**/*bak* 等）
COPY . .

# 确保运行目录存在并授权（COPY 文件 owner 为 root；切回 root 执行 chown，再切回 openbot）
USER root
# 显式清除可能随上下文带进来的备份/运行文件（.dockerignore 只能挡新增，挡不住上一版层里已有的）
# Dockerfile* 用通配：历史副本（Dockerfile.184 / .185 / .pre186 之类）按准确文件名删不掉，会一直烂在镜像里
RUN find /app -maxdepth 4 -type f -name "*.bak*" -delete \
    && find /app -maxdepth 4 -type d -name "__pycache__" -prune -exec rm -rf {} + \
    && rm -rf /app/features/help_docs \
    && rm -f /app/features/autopost/submission_data.json \
    && rm -f /app/Dockerfile* /app/README.md /app/.dockerignore \
    && mkdir -p /app/logs /app/sessions /app/download \
    && chown -R openbot:openbot /app

# 切换到非root用户（继承自上一版）
USER openbot

# Web 查看器端口
EXPOSE 7777

# 启动命令（继承自上一版）
ENTRYPOINT ["python"]
CMD ["main.py"]

