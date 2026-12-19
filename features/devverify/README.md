# DevVerify 豆包 / AI 开发验证插件说明

## 用途
用于 AI 自动化开发与闭环测试，是整个项目的 AI 桥接层：AI 直接通过 HTTP + MTProto 操作 bot，不需要人工点 Telegram。

> 普通用户可以先不用这个插件；它默认只在管理端开放，且写操作需要管理员身份。

## 架构
单进程架构，与其它插件一致：
- 不单独开 web 子进程，路由注册到 core 统一 web（7777）
- 所有逻辑跑在主进程内，直接复用主进程已登录的 MTProto / Bot API
- on-demand：有 HTTP 请求才触发处理，没有跨进程轮询桥

挂载：`/app/features/devverify/`（容器内）；改完发 `/reload_plugins` 热重载。

## 核心能力
1. **基础自动化**：自动发消息 / 发文件、自动读聊天记录、自动查群信息
2. **自动建群**：传入群名自动建群，并把 bot 拉进群
3. **跨插件调用**：作为桥接层可直接调用其它插件
   - 收藏转发（sc_save）
   - 创建下载任务（create_download）
   - 推广转发（promote_start / promote_stop）
   - 群管理（gm_ban / gm_unban / gm_delete / gm_mute）
4. **闭环测试**：AI 自己发指令、自己读结果，全程不需要人工操作 Telegram

## 交互逻辑
HTTP 直接调用 `/api/devverify/*`（挂在 core 统一 web 7777 上），MTProto 操作投递到主进程 loop 执行并同步返回。

### 主要接口
| 端点 | 作用 | 关键参数 |
|------|------|------|
| `/api/devverify/send_message` | 发消息给指定用户/群 | chat_id、text、as_bot（true=bot 发 / false=用户 MTProto） |
| `/api/devverify/chat/messages` | 读取指定对话最近消息 | chat_id、limit |
| `/api/devverify/chat/info` | 查群/用户信息 | chat_id |
| `/api/devverify/create_chat` | 创建新群并自动拉 bot | title |
| `/api/devverify/delete_chat` | 删除群 | chat_id |
| `/api/devverify/send_file` | 发文件/图片 | chat_id、file_path、as_bot |
| `/api/devverify/create_download` | 创建下载任务 | url、chat_id |
| `/api/devverify/promote_start` | 启动推广转发 | cfg_id |
| `/api/devverify/bot/info`、`bot/in_chats` | 查 bot 信息 / 所在群 | - |

### 测试 bot 命令的标准流程
```
1. POST /api/devverify/send_message，as_bot=false，chat_id=<你的 bot id>，text="/ping"
2. 等几秒
3. GET /api/devverify/chat/messages，chat_id=<你的 bot id>，limit=3，读取 bot 回复
```

## 注意事项
1. `chat_id` 填你自己的 bot ID —— 部署后私聊 bot 发 `/id` 就能看到
2. 超级管理员 ID 取 `.env` 里的 `ADMIN_ID`，代码里不硬编码
3. `as_bot=false` 发送的消息，bot 会正常收到并处理命令
4. 改完本插件代码，发 `/reload_plugins` 即可热重载
5. MTProto 刚重启后，需要先给 bot 发一条消息，实体缓存才会生效
6. 有副作用的操作（建群 / 封禁 / 删除 / 向真实群发消息）务必先确认目标
