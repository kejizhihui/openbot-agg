# DevVerify 豆包开发验证插件说明
## 用途
专门给豆包AI开发测试用，是整个OpenBot项目的AI自动化桥接层，直接通过MTProto和bot交互，不用手动操作Telegram。

## 架构（重构后）
单进程架构，与项目其它插件一致：
- 不再单独开 web 子进程，路由注册到 core 统一 web（7777）
- 所有逻辑跑在主进程内，直接用主进程已登录的 MTProto / Bot API
- on-demand：有 HTTP 请求才触发处理，无跨进程轮询桥

挂载：`/app/features/devverify/`（容器内）；修改后发`/reload_plugins`热重载。

## 核心能力
1.  **基础自动化**：自动发消息/文件、自动读取聊天记录、自动查群信息
2.  **自动建群**：传入群名自动创建群，自动把 bot 拉进群
3.  **跨插件调用**：作为AI桥接层，可直接调用项目所有其他插件功能：
    - 调用下载插件创建下载任务（create_download）
    - 调用推广转发插件发推广消息（promote_start/promote_stop）
    - 调用群管理插件执行管理操作（gm_ban/gm_unban/gm_delete/gm_mute）
4.  **闭环测试**：AI自己发指令、自己读结果，全程不需要人工操作Telegram

## 核心交互逻辑
HTTP 直接调用 `/api/devverify/*`（挂 core 统一 web 7777），MTProto 操作投递到主进程 loop 执行并同步返回，无需写表/轮询。

### 主要接口
| 端点 | 作用 | 关键参数 |
|------|------|------|
| `/api/devverify/send_message` | 发消息给指定用户/群 | chat_id、text、as_bot(true=bot发/false=用户MTProto) |
| `/api/devverify/chat/messages` | 读取指定对话最近消息 | chat_id、limit |
| `/api/devverify/chat/info` | 查群/用户信息 | chat_id |
| `/api/devverify/create_chat` | 创建新群，自动把bot拉进群 | title |
| `/api/devverify/delete_chat` | 删除群 | chat_id |
| `/api/devverify/send_file` | 发文件/图片到指定对话 | chat_id、file_path、as_bot |
| `/api/devverify/create_download` | 创建下载任务（调下载插件） | url、chat_id |
| `/api/devverify/promote_start` | 启动推广转发 | cfg_id |
| `/api/devverify/bot/info`、`bot/in_chats` | 查bot信息/所在群 | - |

### 测试bot命令标准流程
```
1. POST /api/devverify/send_message，as_bot=false，chat_id=<bot_id>，text="/xxx命令"
2. 等几秒
3. GET /api/devverify/chat/messages，chat_id=<bot_id>，limit=3，读取bot回复
```

## 注意事项
1. bot_id：<你的 bot 数字 ID>（@你的bot用户名）
2. 超级管理员ID：<你的 Telegram 数字 ID>
3. 用as_bot=false发送的消息，bot会正常收到并处理命令
4. 修改本插件代码后，发`/reload_plugins`热重载即可
5. MTProto刚重启后，需要先给bot发一条消息，实体缓存才会生效
6. 有副作用的操作（建群/封禁/删除/发消息到真实群）需确认目标后再调用
