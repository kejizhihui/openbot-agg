#openbot/features/devverify/ai_tools.py
"""
AI工具定义：把devverify的所有接口包装成function calling的工具
"""
import logging

from core import client_ops

logger = logging.getLogger(__name__)


# 工具定义（给AI看的）
TOOLS = [
    {
        "type": "function",
        "function": {
            "name": "get_group_list",
            "description": "获取所有群/频道列表",
            "parameters": {
                "type": "object",
                "properties": {},
                "required": []
            }
        }
    },
    {
        "type": "function",
        "function": {
            "name": "get_download_tasks",
            "description": "获取所有下载任务列表",
            "parameters": {
                "type": "object",
                "properties": {},
                "required": []
            }
        }
    },
    {
        "type": "function",
        "function": {
            "name": "create_download_by_link",
            "description": "通过链接创建下载任务，可选 filter 只下载指定类型媒体",
            "parameters": {
                "type": "object",
                "properties": {
                    "url": {
                        "type": "string",
                        "description": "Telegram链接，比如 https://t.me/xxx/123"
                    },
                    "filter": {
                        "type": "string",
                        "description": "媒体类型筛选（可选）：all=全部(默认) / video=只视频 / photo=只图片 / document=只文档"
                    },
                    "aggregate": {
                        "type": "boolean",
                        "description": "是否把相册整组一起下载（默认 true）"
                    },
                    "skip_dup": {
                        "type": "boolean",
                        "description": "是否跳过已下载过的重复文件（默认 false）"
                    }
                },
                "required": ["url"]
            }
        }
    },
    {
        "type": "function",
        "function": {
            "name": "send_message",
            "description": "发送消息到指定群或用户",
            "parameters": {
                "type": "object",
                "properties": {
                    "chat_id": {
                        "type": "integer",
                        "description": "目标群/用户ID"
                    },
                    "text": {
                        "type": "string",
                        "description": "要发送的消息内容"
                    },
                    "as_bot": {
                        "type": "boolean",
                        "description": "true用bot发，false用mtproto用户号发"
                    }
                },
                "required": ["chat_id", "text"]
            }
        }
    },
    {
        "type": "function",
        "function": {
            "name": "scan_group_stat",
            "description": "扫描指定群的文件统计",
            "parameters": {
                "type": "object",
                "properties": {
                    "chat_id": {
                        "type": "integer",
                        "description": "要扫描的群ID"
                    }
                },
                "required": ["chat_id"]
            }
        }
    },
    {
        "type": "function",
        "function": {
            "name": "get_promote_configs",
            "description": "获取推广转发配置列表",
            "parameters": {
                "type": "object",
                "properties": {},
                "required": []
            }
        }
    },
    {
        "type": "function",
        "function": {
            "name": "get_bot_status",
            "description": "获取bot运行状态",
            "parameters": {
                "type": "object",
                "properties": {},
                "required": []
            }
        }
    },
    {
        "type": "function",
        "function": {
            "name": "get_current_time",
            "description": "获取当前时间",
            "parameters": {
                "type": "object",
                "properties": {},
                "required": []
            }
        }
    },
    {
        "type": "function",
        "function": {
            "name": "list_tmp_plugins",
            "description": "列出所有临时插件",
            "parameters": {
                "type": "object",
                "properties": {},
                "required": []
            }
        }
    },
    {
        "type": "function",
        "function": {
            "name": "create_tmp_plugin",
            "description": "只用于写插件的辅助文件（.json/.txt 等）。想给 bot 加命令请直接用 deploy_plugin；这里传 .py 会自动转 deploy_plugin。",
            "parameters": {
                "type": "object",
                "properties": {
                    "plugin_name": {
                        "type": "string",
                        "description": "插件名，比如chengyu_jielong"
                    },
                    "file_name": {
                        "type": "string",
                        "description": "辅助文件名，如 data.json；.py 会被强制转成 plugin.py 走 deploy_plugin"
                    },
                    "code": {
                        "type": "string",
                        "description": "完整的插件Python代码"
                    }
                },
                "required": ["plugin_name", "file_name", "code"]
            }
        }
    },
    {
        "type": "function",
        "function": {
            "name": "remove_user",
            "description": "把某个用户踢出群（支持@用户名或数字ID）",
            "parameters": {
                "type": "object",
                "properties": {
                    "chat_id": {"type": "integer", "description": "群ID"},
                    "user_id": {"type": "string", "description": "要踢的用户，支持@用户名或数字ID"}
                },
                "required": ["chat_id", "user_id"]
            }
        }
    },
    {
        "type": "function",
        "function": {
            "name": "add_user",
            "description": "把某个用户拉进群（支持@用户名或数字ID）",
            "parameters": {
                "type": "object",
                "properties": {
                    "chat_id": {"type": "integer", "description": "群ID"},
                    "user_id": {"type": "string", "description": "要拉的用户，支持@用户名或数字ID"}
                },
                "required": ["chat_id", "user_id"]
            }
        }
    },
    {
        "type": "function",
        "function": {
            "name": "get_recent_logs",
            "description": "查看最近的运行日志（用于调试插件/排查问题）",
            "parameters": {
                "type": "object",
                "properties": {"lines": {"type": "integer", "description": "要看的行数，默认50"}},
                "required": []
            }
        }
    },
    {
        "type": "function",
        "function": {
            "name": "get_project_capabilities",
            "description": "查看整个项目所有插件的能力（插件名、类型、注册的命令、描述），含临时插件；新插件加入后用scan_capabilities更新",
            "parameters": {
                "type": "object",
                "properties": {},
                "required": []
            }
        }
    },
    {
        "type": "function",
        "function": {
            "name": "scan_capabilities",
            "description": "重新扫描整个项目，自动发现新加入的插件/临时插件的能力",
            "parameters": {
                "type": "object",
                "properties": {},
                "required": []
            }
        }
    },
    {
        "type": "function",
        "function": {
            "name": "download_stop",
            "description": "停止指定的下载任务",
            "parameters": {
                "type": "object",
                "properties": {"jid": {"type": "integer", "description": "下载任务ID"}},
                "required": ["jid"]
            }
        }
    },
    {
        "type": "function",
        "function": {
            "name": "download_continue",
            "description": "继续已停止的下载任务（从断点继续）",
            "parameters": {
                "type": "object",
                "properties": {"jid": {"type": "integer", "description": "下载任务ID"}},
                "required": ["jid"]
            }
        }
    },
    {
        "type": "function",
        "function": {
            "name": "download_delete",
            "description": "删除下载任务（保留已下载文件）",
            "parameters": {
                "type": "object",
                "properties": {"jid": {"type": "integer", "description": "下载任务ID"}},
                "required": ["jid"]
            }
        }
    },
    {
        "type": "function",
        "function": {
            "name": "mtproto_status",
            "description": "查询MTProto登录状态（是否登录、登录账号）",
            "parameters": {
                "type": "object",
                "properties": {},
                "required": []
            }
        }
    },
    {
        "type": "function",
        "function": {
            "name": "read_project_file",
            "description": "读取项目内任意文件的源码内容（只读，不修改）。用于吃透插件/临时插件/core的实现逻辑。路径以 /app/ 开头。文件大时分段读：先不传 offset 读开头，返回的提示会告诉你下段 offset 从哪开始，再传 offset 读下一段。",
            "parameters": {
                "type": "object",
                "properties": {
                    "path": {"type": "string", "description": "项目内文件路径，必须以 /app/ 开头，如 /app/features/tunnel/plugin.py"},
                    "offset": {"type": "integer", "description": "从第几个字符开始读（默认0，分段读时传上一段的 offset+limit）"},
                    "limit": {"type": "integer", "description": "本次最多读多少字符（默认2500，最大10000）"}
                },
                "required": ["path"]
            }
        }
    },
    {
        "type": "function",
        "function": {
            "name": "http_get",
            "description": "发起只读HTTP GET请求获取响应。用于探测内网服务状态、查公网隧道地址（如 GET http://openbot-tunnel:1314）、测试接口等",
            "parameters": {
                "type": "object",
                "properties": {
                    "url": {"type": "string", "description": "要GET的URL"},
                    "timeout": {"type": "integer", "description": "超时秒数，默认5"}
                },
                "required": ["url"]
            }
        }
    },
    {
        "type": "function",
        "function": {
            "name": "create_chat",
            "description": "创建一个新群聊，并自动把bot拉进群（可用于建审稿群、发布群等）。若用户要求把创建者/管理员/自己拉进群，usernames 传['your_admin_username']（你自己的 @用户名）。",
            "parameters": {
                "type": "object",
                "properties": {
                    "title": {
                        "type": "string",
                        "description": "群名，比如发布群"
                    },
                    "usernames": {
                        "type": "array",
                        "items": {"type": "string"},
                        "description": "可选，额外要拉入群用户的@用户名列表，如拉管理员传['your_admin_username']"
                    }
                },
                "required": ["title"]
            }
        }
    },
    {
        "type": "function",
        "function": {
            "name": "reload_plugins",
            "description": "重新加载所有插件（包括临时插件）",
            "parameters": {
                "type": "object",
                "properties": {},
                "required": []
            }
        }
    },
    {
        "type": "function",
        "function": {
            "name": "record_memory_note",
            "description": "自主学习：把这次干中学到的、以后还用得上的长期信息（新规则/踩坑修复/接口变化/新功能用法/结论）写一条说明存进bot记忆投喂箱，供以后任何AI读取。只在信息确实长期有用时调用，不要记流水账、不要记一次性任务。",
            "parameters": {
                "type": "object",
                "properties": {
                    "title": {
                        "type": "string",
                        "description": "记录标题，如'群名乱码避免规则'、'下载续传机制说明'"
                    },
                    "content": {
                        "type": "string",
                        "description": "内容，人话写清楚：背景/做了什么/为什么/注意什么"
                    }
                },
                "required": ["title", "content"]
            }
        }
    },
    {
        "type": "function",
        "function": {
            "name": "get_download_engine_status",
            "description": "获取下载引擎状态：任务总数/进行中/已完成/已取消/按状态统计（对应 /at 引擎状态 + /dls 汇总）",
            "parameters": {
                "type": "object",
                "properties": {},
                "required": []
            }
        }
    },
    {
        "type": "function",
        "function": {
            "name": "clear_download_tasks",
            "description": "清理所有已完成+已取消的任务记录（对应 /dl_clear），释放任务列表空间。返回清理数量",
            "parameters": {
                "type": "object",
                "properties": {},
                "required": []
            }
        }
    },
    {
        "type": "function",
        "function": {
            "name": "get_group_detail",
            "description": "获取指定群的群管理配置详情（对应 /groupinfo）：发言权限模式、关键词过滤、防刷屏、群设置等",
            "parameters": {
                "type": "object",
                "properties": {
                    "chat_id": {
                        "type": "integer",
                        "description": "要查详情的群ID"
                    }
                },
                "required": ["chat_id"]
            }
        }
    },
    {
        "type": "function",
        "function": {
            "name": "unban_user",
            "description": "解封用户（对应 /unban）：从指定群移除封禁",
            "parameters": {
                "type": "object",
                "properties": {
                    "chat_id": {
                        "type": "integer",
                        "description": "要解封的群ID"
                    },
                    "user_id": {
                        "type": "integer",
                        "description": "要解封的用户ID"
                    }
                },
                "required": ["chat_id", "user_id"]
            }
        }
    },
    {
        "type": "function",
        "function": {
            "name": "delete_all_messages",
            "description": "删除某用户在某群内的全部历史消息（对应 /delall，走 MTProto）",
            "parameters": {
                "type": "object",
                "properties": {
                    "chat_id": {
                        "type": "integer",
                        "description": "目标群ID"
                    },
                    "user_id": {
                        "type": "integer",
                        "description": "要删消息的用户ID"
                    }
                },
                "required": ["chat_id", "user_id"]
            }
        }
    },
    {
        "type": "function",
        "function": {
            "name": "set_group_config",
            "description": "修改群管理配置（对应 /gm）：读现有配置后合并更新字段，如 enabled/mode/whitelist/kw/kw_action/flood_enabled/no_forwards/slow_enabled 等",
            "parameters": {
                "type": "object",
                "properties": {
                    "chat_id": {
                        "type": "integer",
                        "description": "要修改的群ID"
                    },
                    "config": {
                        "type": "object",
                        "description": "要更新的字段，例如 {\"enabled\": true, \"mode\": \"wl\", \"whitelist\": [123,456]}；只更新传入的字段"
                    }
                },
                "required": ["chat_id", "config"]
            }
        }
    },
    {
        "type": "function",
        "function": {
            "name": "list_managed_groups",
            "description": "列出所有已配置群管理的群（对应 gm 管理数据 gm_groups，含启用状态）。比 get_group_list 更准：直接查群管理库，不看前20个群",
            "parameters": {
                "type": "object",
                "properties": {},
                "required": []
            }
        }
    },
    {
        "type": "function",
        "function": {
            "name": "execute_command",
            "description": "在容器内执行系统命令（对应 /python，管理员级）。拥有完整执行权限，可运行脚本/查系统/做验证，只在可信调试场景使用。命令结果返回 stdout/stderr。",
            "parameters": {
                "type": "object",
                "properties": {
                    "command": {"type": "string", "description": "要执行的 shell 命令，如 ls /app"},
                    "timeout": {"type": "integer", "description": "超时秒数，默认30，最大120"}
                },
                "required": ["command"]
            }
        }
    },
    {
        "type": "function",
        "function": {
            "name": "reset_poll",
            "description": "重置要命令：强制重建 PTB 轮询（命令链路兜底，无需重启容器）。当发 /ping 或命令无响应（轮询僵死）时调用，30s 内自动冷却防重复。",
            "parameters": {
                "type": "object",
                "properties": {
                    "reason": {"type": "string", "description": "可选，触发原因，便于日志追溯"}
                },
                "required": []
            }
        }
    },
    {
        "type": "function",
        "function": {
            "name": "sc_save_to_favorites",
            "description": "把指定群的某条消息转存到收藏夹（对应 /sc）。",
            "parameters": {
                "type": "object",
                "properties": {
                    "from_chat_id": {"type": "integer", "description": "来源群/频道ID"},
                    "message_id": {"type": "integer", "description": "要转存的消息ID"},
                    "tags_text": {"type": "string", "description": "可选，转存时的标签/备注文字"}
                },
                "required": ["from_chat_id", "message_id"]
            }
        }
    },
    {
        "type": "function",
        "function": {
            "name": "get_disk_usage",
            "description": "查看磁盘使用情况（对应 /disk）：总量/已用/剩余/占用百分比，优先看下载目录所在盘",
            "parameters": {
                "type": "object",
                "properties": {},
                "required": []
            }
        }
    },
    {
        "type": "function",
        "function": {
            "name": "list_admins",
            "description": "列出本 bot 的所有管理员（对应 /admins 只读）：所有者(owner)与管理员(admin)，数据源 .env ADMIN_ID/ADMIN_LIST + web 权限配置",
            "parameters": {
                "type": "object",
                "properties": {},
                "required": []
            }
        }
    },
    {
        "type": "function",
        "function": {
            "name": "get_autopost_config",
            "description": "查看投稿/自动发布配置（对应 autopost /setgroup）：当前审稿群(GROUP_ID)与发布频道(PUBLISH_CHANNEL_ID)",
            "parameters": {
                "type": "object",
                "properties": {},
                "required": []
            }
        }
    },
    {
        "type": "function",
        "function": {
            "name": "create_favorite_download",
            "description": "从收藏夹(Saved Messages)创建下载任务（对应 /dl me），可选 filter 只下载指定类型媒体",
            "parameters": {
                "type": "object",
                "properties": {
                    "filter": {"type": "string", "description": "媒体类型筛选（可选）：all=全部 / video=只视频 / photo=只图片"}
                },
                "required": []
            }
        }
    },
    {
        "type": "function",
        "function": {
            "name": "digest_feed_list",
            "description": "列出投喂箱未消化文件清单（带投喂人/时间/行数/指纹/首行摘要）。先看摘要判断相关性，分批消化（优先当前状态/命令手册类高频），别一次拉太多；再用 read_feed_section 逐个读，提炼要点写入日记(write_note)，最后 mark_feed_digested 标记已消化。已消化的不重复列。",
            "parameters": {
                "type": "object",
                "properties": {},
                "required": []
            }
        }
    },
    {
        "type": "function",
        "function": {
            "name": "read_feed_section",
            "description": "读投喂箱某文件的某一段原文（可按关键词定位），用于消化吃透或回溯核对历史版本。file 为相对投喂箱根的文件路径（见 digest_feed_list 返回的 file 字段）。",
            "parameters": {
                "type": "object",
                "properties": {
                    "file": {"type": "string", "description": "投喂文件相对路径，如 'admin/01-长期偏好.md'"},
                    "keyword": {"type": "string", "description": "可选：定位关键词，返回该词前后的一段"},
                    "max_chars": {"type": "integer", "description": "可选：返回最大字符数，默认1500"}
                },
                "required": ["file"]
            }
        }
    },
    {
        "type": "function",
        "function": {
            "name": "mark_feed_digested",
            "description": "标记投喂文件已消化（写入 digest_index），之后不再重复注入/重复吃。必须在确认已吃透该文件并沉淀进记忆后才调用。",
            "parameters": {
                "type": "object",
                "properties": {
                    "file": {"type": "string", "description": "投喂文件相对路径，如 'admin/01-长期偏好.md'"}
                },
                "required": ["file"]
            }
        }
    },
    {
        "type": "function",
        "function": {
            "name": "list_memory_index",
            "description": "看日记目录索引（ai_memory）：知识库按分类文件夹+编号、变更日志按日期，附每文件首行摘要。AI 靠目录定位，要细节再用 read_knowledge_file 点开。",
            "parameters": {
                "type": "object",
                "properties": {},
                "required": []
            }
        }
    },
    {
        "type": "function",
        "function": {
            "name": "read_knowledge_file",
            "description": "读知识库/变更日志某个 .md 文件（定位后点开，如 '知识库/项目知识/1-整体架构.md'）。只在索引不够时才调用。",
            "parameters": {
                "type": "object",
                "properties": {
                    "file": {"type": "string", "description": "ai_memory 内文件相对路径，如 '知识库/项目知识/1-整体架构.md'"},
                    "max_chars": {"type": "integer", "description": "可选：返回最大字符数，默认1500"}
                },
                "required": ["file"]
            }
        }
    },
    {
        "type": "function",
        "function": {
            "name": "write_note",
            "description": "把提炼的知识写入日记知识库：自动按分类文件夹+编号建文件（如 知识库/项目知识/2-xxx.md）。分类仅限 项目知识/命令手册/踩坑记录。source 可填来源（如'投喂箱 02-xxx.md'）做溯源。写守卫：只能写 ai_memory，不能写项目代码。",
            "parameters": {
                "type": "object",
                "properties": {
                    "category": {"type": "string", "description": "分类：项目知识/命令手册/踩坑记录"},
                    "title": {"type": "string", "description": "条目标题（会作为文件名）"},
                    "content": {"type": "string", "description": "内容正文"},
                    "source": {"type": "string", "description": "可选：来源溯源，如'投喂箱 02-当前状态.md'"}
                },
                "required": ["category", "title", "content"]
            }
        }
    },
    {
        "type": "function",
        "function": {
            "name": "record_change_log",
            "description": "记录一次项目代码改动到 变更日志/（改项目文件/插件后必记）。AI 靠变更日志追踪项目演进，不用每次全读源码。写守卫：只能写 ai_memory，不能写项目代码。",
            "parameters": {
                "type": "object",
                "properties": {
                    "files": {"type": "string", "description": "改动涉及的文件（逗号分隔，如 'core/watch_monitor.py, core/web_bridge.py'）"},
                    "reason": {"type": "string", "description": "为什么改"},
                    "detail": {"type": "string", "description": "改动要点"}
                },
                "required": ["files"]
            }
        }
    },
    {
        "type": "function",
        "function": {
            "name": "get_chat_messages",
            "description": "读取指定群/用户/频道的最近消息记录（对应 web 读群消息接口）。用于复盘聊天记录、看 bot 私聊/群里说了什么、核对命令执行结果。返回按时间倒序的最近 limit 条消息（含发送者、时间、文本）。",
            "parameters": {
                "type": "object",
                "properties": {
                    "chat_id": {"type": "integer", "description": "要读取消息的群/用户/频道ID（bot 私聊=管理员用户ID）"},
                    "limit": {"type": "integer", "description": "读取最近多少条，默认20，最大50"}
                },
                "required": ["chat_id"]
            }
        }
    },
    {
        "type": "function",
        "function": {
            "name": "deploy_plugin",
            "description": "【插件流水线·主入口】装临时插件就用它：备份 → 写入 → 编译校验 → 登记启用 → 热重载 → 读回真实命令 → 失败回滚。推荐用「包裹模式」：只给 command 和 body，imports 和 register 由框架自动生成，不用你写 import。",
            "parameters": {
                "type": "object",
                "properties": {
                    "plugin_name": {"type": "string", "description": "插件目录名，只能字母数字下划线短横线，如 hello"},
                    "command": {"type": "string", "description": "命令名，不带斜杠，如 zztime（包裹模式必填）"},
                    "body": {"type": "string", "description": "只写 async handler 的函数体（会自动缩进进 async def _handler(update, context)）。可用 update.message.reply_text('文本')、context.args 以及 datetime/time/random/json/re（已自动导入）。例：\nawait update.message.reply_text('hi')"},
                    "code": {"type": "string", "description": "整份 plugin.py 代码（仅在需要多个命令/复杂逻辑时用，必须含 register(manager) 且用 core.command_registry.register_handler）"},
                    "description": {"type": "string", "description": "命令在 Telegram / 菜单里显示的一句话说明，如“看当前时间”"}
                },
                "required": ["plugin_name"]
            }
        }
    },
    {
        "type": "function",
        "function": {
            "name": "delete_plugin",
            "description": "删除临时插件：移除目录 + 从启用列表移除 + 热重载 + 校验相关命令已消失。必须先传 confirm=true，否则只返回提示不执行。",
            "parameters": {
                "type": "object",
                "properties": {
                    "plugin_name": {"type": "string", "description": "要删除的临时插件目录名"},
                    "confirm": {"type": "boolean", "description": "删除是不可逆操作，必须显式传 true"}
                },
                "required": ["plugin_name"]
            }
        }
    },
    {
        "type": "function",
        "function": {
            "name": "set_plugin_enabled",
            "description": "启用/停用临时插件（只改 config.json 的启用列表并热重载，不删文件，随时可切回）。",
            "parameters": {
                "type": "object",
                "properties": {
                    "plugin_name": {"type": "string", "description": "临时插件目录名"},
                    "enabled": {"type": "boolean", "description": "true=启用，false=停用"}
                },
                "required": ["plugin_name", "enabled"]
            }
        }
    },
    {
        "type": "function",
        "function": {
            "name": "get_plugin_template",
            "description": "获取临时插件标准骨架代码（register(manager) + CommandHandler + 帮助文本）。写插件前先拿这个，别凭记忆猜写法。",
            "parameters": {"type": "object", "properties": {}, "required": []}
        }
    },
    {
        "type": "function",
        "function": {
            "name": "check_command",
            "description": "检查某个命令是否真的已注册到运行中的消息处理器（验收用）。传 command 如 ping 或 /ping。",
            "parameters": {
                "type": "object",
                "properties": {
                    "command": {"type": "string", "description": "命令名，带不带斜杠都行"}
                },
                "required": ["command"]
            }
        }
    },
    {
        "type": "function",
        "function": {
            "name": "get_plugin_detail",
            "description": "查看单个临时插件的详情：是否启用、文件清单、plugin.py 前部源码。",
            "parameters": {
                "type": "object",
                "properties": {
                    "plugin_name": {"type": "string", "description": "临时插件目录名"}
                },
                "required": ["plugin_name"]
            }
        }
    },
    {
        "type": "function",
        "function": {
            "name": "get_plugin_logs",
            "description": "读取某个插件最近的日志行（按插件名过滤日志文件），用于排查加载失败或运行期报错。",
            "parameters": {
                "type": "object",
                "properties": {
                    "plugin_name": {"type": "string", "description": "插件名（临时插件名或 features 下的模块名）"},
                    "lines": {"type": "integer", "description": "最多返回多少行，默认 50，最大 200"}
                },
                "required": ["plugin_name"]
            }
        }
    },
    {
        "type": "function",
        "function": {
            "name": "get_tunnel_status",
            "description": "查询公网隧道当前状态与地址（对应 /clweb）：连通状态、quick tunnel 域名。",
            "parameters": {"type": "object", "properties": {}, "required": []}
        }
    },
    {
        "type": "function",
        "function": {
            "name": "get_group_members",
            "description": "查询群成员规模与管理员名单（人数 + 管理员/所有者列表）。用于判断谁能管群、群有多大。",
            "parameters": {
                "type": "object",
                "properties": {
                    "chat_id": {"type": "integer", "description": "群ID（负值）"},
                    "limit": {"type": "integer", "description": "管理员最多返回多少个，默认 50"}
                },
                "required": ["chat_id"]
            }
        }
    },
    {
        "type": "function",
        "function": {
            "name": "get_permission_matrix",
            "description": "查询权限矩阵（对应 /admins 的权限部分）：owners、admins，以及每条命令谁能用。传 command 只看单条。",
            "parameters": {
                "type": "object",
                "properties": {
                    "command": {"type": "string", "description": "可选，如 /ban，只查这一条"}
                },
                "required": []
            }
        }
    },
    {
        "type": "function",
        "function": {
            "name": "get_download_queue",
            "description": "查询下载队列明细：正在下载/排队/暂停的任务清单（不是只看总数）。",
            "parameters": {
                "type": "object",
                "properties": {
                    "limit": {"type": "integer", "description": "最多返回多少条，默认 15"}
                },
                "required": []
            }
        }
    },
    {
        "type": "function",
        "function": {
            "name": "ban_user",
            "description": "封禁用户（对应 /ban）：把用户从指定群踢出并封禁。危险操作，仅 owner 使用。",
            "parameters": {
                "type": "object",
                "properties": {
                    "chat_id": {"type": "integer", "description": "群ID"},
                    "user_id": {"type": "integer", "description": "要封禁的用户ID"}
                },
                "required": ["chat_id", "user_id"]
            }
        }
    },
    {
        "type": "function",
        "function": {
            "name": "mute_user",
            "description": "禁言用户：在规定分钟内禁止发言（对应群管理里的 mute）。",
            "parameters": {
                "type": "object",
                "properties": {
                    "chat_id": {"type": "integer", "description": "群ID"},
                    "user_id": {"type": "integer", "description": "用户ID"},
                    "minutes": {"type": "integer", "description": "禁言分钟数，默认 10"}
                },
                "required": ["chat_id", "user_id"]
            }
        }
    },
    {
        "type": "function",
        "function": {
            "name": "add_admin",
            "description": "添加普通管理员（对应 /add_admin）：写入权限矩阵 admins，立即生效。",
            "parameters": {
                "type": "object",
                "properties": {
                    "user_id": {"type": "integer", "description": "要提升为管理员的用户ID"}
                },
                "required": ["user_id"]
            }
        }
    },
    {
        "type": "function",
        "function": {
            "name": "remove_admin",
            "description": "移除普通管理员（对应 /remove_admin）：从权限矩阵 admins 中删除。",
            "parameters": {
                "type": "object",
                "properties": {
                    "user_id": {"type": "integer", "description": "要撤销管理员权限的用户ID"}
                },
                "required": ["user_id"]
            }
        }
    },
    {
        "type": "function",
        "function": {
            "name": "set_autopost_config",
            "description": "设置投稿审稿群/发布频道（对应 /setgroup sg|fs）：写入 submission_data.json 并同步内存，立即生效。",
            "parameters": {
                "type": "object",
                "properties": {
                    "review_group_id": {"type": "integer", "description": "审稿群ID（负值），不改就不传"},
                    "publish_channel_id": {"type": "integer", "description": "发布频道ID（负值），不改就不传"}
                },
                "required": []
            }
        }
    },
    {
        "type": "function",
        "function": {
            "name": "set_group_profile",
            "description": "修改群资料（对应 /setgroup 的群名/简介部分）：群标题、群简介。",
            "parameters": {
                "type": "object",
                "properties": {
                    "chat_id": {"type": "integer", "description": "群ID"},
                    "title": {"type": "string", "description": "新群名，不改就不传"},
                    "description": {"type": "string", "description": "新群简介，不改就不传"}
                },
                "required": ["chat_id"]
            }
        }
    }
]


# 工具函数映射（实际执行的函数）
async def _get_group_list(manager):
    """获取群列表"""
    import httpx
    async with httpx.AsyncClient() as client:
        resp = await client.get("http://127.0.0.1:7777/api/groups")
        data = resp.json()
        groups = data.get("groups", [])
        # 返回前20个群的群名和chat_id，方便AI查找
        group_list = [{"chat_id": g.get("id"), "name": g.get("name", "未知")} for g in groups[:20]]
        return {
            "total": len(groups),
            "groups": group_list,
            "message": f"当前共有{len(groups)}个群/频道，前20个群：{', '.join([g['name'] for g in group_list])}"
        }


async def _get_download_tasks(manager):
    """获取下载任务"""
    import httpx
    async with httpx.AsyncClient() as client:
        resp = await client.get("http://127.0.0.1:7777/api/data")
        data = resp.json()
        tasks = data.get("tasks", [])
        return {"total": len(tasks), "tasks": tasks[:10]}


async def _create_download_by_link(manager, url: str, filter: str = "all", aggregate: bool = True, skip_dup: bool = False):
    """通过链接创建下载任务（支持 filter 只下载指定类型媒体）"""
    import httpx
    flt = (filter or "all").strip().lower()
    if flt not in ("all", "video", "photo", "document"):
        flt = "all"
    async with httpx.AsyncClient() as client:
        resp = await client.post(
            "http://127.0.0.1:7777/api/download_by_link",
            json={"url": url, "filter": flt, "aggregate": aggregate, "skip_dup": skip_dup}
        )
        return resp.json()


async def _send_message(manager, chat_id: int, text: str, as_bot: bool = True):
    """发送消息"""
    import httpx
    async with httpx.AsyncClient() as client:
        resp = await client.post(
            "http://127.0.0.1:7777/api/devverify/send_message",
            json={"chat_id": chat_id, "text": text, "as_bot": as_bot}
        )
        return resp.json()


async def _scan_group_stat(manager, chat_id: int):
    """扫描群统计"""
    import httpx
    async with httpx.AsyncClient() as client:
        resp = await client.post(
            "http://127.0.0.1:7777/api/scan_one_stat",
            json={"chat_id": chat_id}
        )
        return resp.json()


async def _get_promote_configs(manager):
    """获取推广配置"""
    import httpx
    async with httpx.AsyncClient() as client:
        resp = await client.get("http://127.0.0.1:7777/api/promote/configs")
        return resp.json()


async def _get_bot_status(manager):
    """获取bot状态"""
    username = ""
    try:
        username = str((getattr(manager, "config", {}) or {}).get("BOT_USERNAME", "") or "")
    except Exception:
        username = ""
    return {
        "bot": ("@" + username) if username else "(未配置 BOT_USERNAME)",
        "mtproto": "已登录",
        "web": "运行中 (7777)"
    }


async def _get_current_time(manager):
    """获取当前时间"""
    from datetime import datetime
    now = datetime.now()
    return {
        "current_time": now.strftime("%Y-%m-%d %H:%M:%S"),
        "weekday": now.strftime("%A")
    }


async def _list_tmp_plugins(manager):
    """列出所有临时插件"""
    import os
    project_root = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
    tmp_dir = os.path.join(project_root, "tmp_plugins")
    
    if not os.path.exists(tmp_dir):
        return {"plugins": [], "message": "没有临时插件"}
    
    plugins = []
    for plugin_name in os.listdir(tmp_dir):
        plugin_path = os.path.join(tmp_dir, plugin_name)
        if os.path.isdir(plugin_path) and not plugin_name.startswith("."):
            files = [f for f in os.listdir(plugin_path) if f.endswith(".py")]
            plugins.append({
                "name": plugin_name,
                "files": files
            })
    
    return {
        "total": len(plugins),
        "plugins": plugins,
        "message": f"共有{len(plugins)}个临时插件"
    }


async def _create_tmp_plugin(manager, plugin_name: str, file_name: str, code: str):
    """创建临时插件（受最底层写守卫约束，只允许写 tmp_plugins/）
    plugin.py 一律转交 deploy_plugin：写文件本身不会生效，必须登记 config.json + 热重载"""
    import os
    from features.devverify.path_guard import guard_write
    _fn = (file_name or "plugin.py").strip()
    if _fn.lower().endswith(".py"):
        res = await _deploy_plugin(manager, plugin_name, code)
        res["note"] = ("create_tmp_plugin 已自动改走 deploy_plugin（登记+热重载+校验）；"
                       "插件入口文件名固定 plugin.py，已忽略传入的 " + _fn)
        return res

    project_root = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
    plugin_dir = os.path.join(project_root, "tmp_plugins", plugin_name)
    file_path = os.path.join(plugin_dir, file_name)

    # 先过守卫（目录 + 文件都校验，且必须早于 makedirs/write，防穿越路径逃出 tmp_plugins）
    ok, err = guard_write(plugin_dir)
    if not ok:
        return {"success": False, "error": err, "message": "❌ 已拦截：临时插件只能写入 tmp_plugins/ 目录"}
    ok, err = guard_write(file_path)
    if not ok:
        return {"success": False, "error": err, "message": "❌ 已拦截：临时插件只能写入 tmp_plugins/ 目录"}

    # 守卫通过后才创建目录并写文件
    os.makedirs(plugin_dir, exist_ok=True)
    with open(file_path, "w", encoding="utf-8") as f:
        f.write(code)
    
    return {
        "success": True,
        "path": f"tmp_plugins/{plugin_name}/{file_name}",
        "message": f"✅ 辅助文件 {file_name} 已写入；插件入口仍必须叫 plugin.py，改完用 reload_plugins 重载。"
    }


async def _create_chat(manager, title: str, usernames: list = None):
    """创建群聊，自动拉bot入群"""
    import httpx
    title = (title or "").strip()  # 清洗 AI 可能带的换行/空白
    payload = {"title": title, "usernames": usernames or []}
    async with httpx.AsyncClient() as client:
        resp = await client.post(
            "http://127.0.0.1:7777/api/devverify/create_chat",
            json=payload
        )
        return resp.json()


async def _remove_user(manager, chat_id: int, user_id: str):
    """踢人出群"""
    import httpx
    async with httpx.AsyncClient() as client:
        resp = await client.post(
            "http://127.0.0.1:7777/api/devverify/gm_ban",
            json={"chat_id": chat_id, "user_id": user_id}
        )
        return resp.json()


async def _add_user(manager, chat_id: int, user_id: str):
    """拉人进群"""
    import httpx
    async with httpx.AsyncClient() as client:
        resp = await client.post(
            "http://127.0.0.1:7777/api/devverify/add_user_to_chat",
            json={"chat_id": chat_id, "user_id": user_id}
        )
        return resp.json()


async def _get_recent_logs(manager, lines: int = 50):
    """查看最近日志"""
    import httpx
    async with httpx.AsyncClient() as client:
        resp = await client.get(
            "http://127.0.0.1:7777/api/devverify/logs/tail",
            params={"lines": lines}
        )
        return resp.json()


async def _get_project_capabilities(manager):
    """查看整个项目插件能力（精简返回，避免上下文超限）"""
    import httpx
    async with httpx.AsyncClient() as client:
        resp = await client.get("http://127.0.0.1:7777/api/devverify/capabilities")
        cap = resp.json().get("data", {})
    feat = cap.get("features", {})
    tpl = cap.get("tmp_plugins", {})
    summary = {"features": {}}
    for name, info in feat.items():
        summary["features"][name] = {
            "commands": info.get("commands", []),
            # [FIX-20261024-C-09] scanner 输出 key 为 "desc"，原误读 "description"
            "description": (info.get("desc") or info.get("description") or "")[:60],
        }
    if tpl:
        summary["tmp_plugins"] = {
            name: {"commands": info.get("commands", [])} for name, info in tpl.items()
        }
    return summary


async def _scan_capabilities(manager):
    """重新扫描项目能力"""
    import httpx
    async with httpx.AsyncClient() as client:
        resp = await client.post("http://127.0.0.1:7777/api/devverify/capabilities/scan")
        return resp.json()


async def _download_stop(manager, jid: int):
    """停止下载任务"""
    import httpx
    async with httpx.AsyncClient() as client:
        resp = await client.post("http://127.0.0.1:7777/api/devverify/download/stop", json={"jid": jid})
        return resp.json()


async def _download_continue(manager, jid: int):
    """继续下载任务"""
    import httpx
    async with httpx.AsyncClient() as client:
        resp = await client.post("http://127.0.0.1:7777/api/devverify/download/continue", json={"jid": jid})
        return resp.json()


async def _download_delete(manager, jid: int):
    """删除下载任务"""
    import httpx
    async with httpx.AsyncClient() as client:
        resp = await client.post("http://127.0.0.1:7777/api/devverify/download/delete", json={"jid": jid})
        return resp.json()


async def _mtproto_status(manager):
    """查 MTProto 登录状态"""
    import httpx
    async with httpx.AsyncClient() as client:
        resp = await client.get("http://127.0.0.1:7777/api/devverify/mtproto/status")
        return resp.json()


async def _read_project_file(manager, path: str, offset: int = 0, limit: int = 2500):
    """读取项目内文件（只读），供 AI 吃透插件实现。返回限长，超长可分段读，防上下文超限"""
    path = path.replace("\\", "/")
    if path != "/app" and not path.startswith("/app/"):
        return {"error": "只能读取项目内 /app/ 下的文件", "path": path}
    # [FIX-20261201-H-01] 真实路径校验：前缀判断挡不住 /app/../../etc/xxx 这类穿越，
    #   写侧有 path_guard 硬守卫，读侧原来没有 → 补齐 realpath 解析后再比一次根目录。
    import os as _os
    try:
        _root = _os.path.realpath("/app")
        _real = _os.path.realpath(path)
    except Exception as e:
        return {"error": f"路径解析失败: {e}", "path": path}
    if _real != _root and not _real.startswith(_root + _os.sep):
        return {"error": "安全守卫：路径越出项目根目录，已拒绝", "path": path}
    # [FIX-20261024-C-04] 安全守卫：拒绝读取 .env 及含 token/key/secret 关键字的文件
    # [FIX-20261201-H-01] 同时按真实路径校验关键字（防用相对路径绕过关键字）
    _lower = (_real + " " + path).lower()
    if _lower.endswith(".env") or ".env." in _lower:
        return {"error": "安全守卫：禁止读取 .env 配置文件（含密钥）", "path": path}
    for _kw in ("token", "secret", "api_hash", "api_id", "private_key", ".pem", ".key", ".credential"):
        if _kw in _lower:
            return {"error": f"安全守卫：路径含敏感关键字 '{_kw}'，禁止读取", "path": path}
    try:
        with open(_real, encoding="utf-8") as f:
            content = f.read()
        # [FIX-20261024-C-04] 读取结果做敏感串掩码（掩码规则：匹配 KEY=value 形式的值替换为 ***）
        import re as _re
        content = _re.sub(
            r'((?:TOKEN|SECRET|PASSWORD|API_HASH|API_KEY|BOT_TOKEN|WEB_AUTH_TOKEN)\s*=\s*)(["\']?).*?\2',
            r'\1***', content, flags=_re.IGNORECASE)
        total = len(content)
        seg = content[offset:offset + limit]
        more = offset + limit < total
        return {
            "path": path, "content": seg, "offset": offset, "total": total,
            "truncated": more,
            "提示": ("文件总长 %d 字符，已读 %d-%d。若需继续，下次传 offset=%d 读下一段。"
                     % (total, offset, offset + len(seg), offset + len(seg)) if more else "已读完整文件")
        }
    except Exception as e:
        return {"error": str(e), "path": path}


async def _http_get(manager, url: str, timeout: int = 5):
    """只读 HTTP GET，供 AI 探测服务/查动态状态（如隧道公网地址）"""
    import httpx
    try:
        async with httpx.AsyncClient(timeout=timeout, follow_redirects=True) as client:
            resp = await client.get(url)
        return {"url": url, "status": resp.status_code, "body": resp.text[:20000]}
    except Exception as e:
        return {"url": url, "error": str(e)}


async def _reload_plugins(manager):
    """重新加载所有插件（返回逐项真实结果，不再无脑报成功）"""
    try:
        results = await _reload_and_report(manager)
        if not results:
            return {"success": False, "message": "⚠️ 重载执行了但没拿到结果，可能扫描器异常"}
        # [FIX-20261214-ST1] 成败改走 outcome_of()（原来按 status 前缀，跳过段也不完整）
        from core.plugin_scanner import outcome_of
        ok = [r for r in results if outcome_of(r) == "success"]
        bad = [r for r in results if outcome_of(r) == "failed"]
        msg = f"🔄 重载完成：成功 {len(ok)} / 共 {len(results)}"
        if bad:
            msg += "；异常：" + "，".join(f"{r.get('name')}={r.get('status')}" for r in bad[:10])
        return {"success": not bad, "total": len(results), "loaded": len(ok),
                "problems": [{"name": r.get("name"), "status": r.get("status")} for r in bad],
                "message": msg}
    except Exception as e:
        return {"success": False, "error": str(e), "message": f"❌ 重新加载失败：{e}"}


async def _record_memory_note(manager, title: str, content: str):
    """自主学习：写一条长期说明进投喂箱 /app/feed_box（受最底层写守卫约束）"""
    import os
    import re
    from datetime import datetime
    from features.devverify.path_guard import guard_write
    feed_dir = "/app/feed_box"
    if not os.path.isdir(feed_dir):
        return {"success": False, "error": "投喂箱未挂载", "message": "投喂箱目录 /app/feed_box 不存在"}
    # 标题清理成安全文件名
    safe = re.sub(r'[\\/:*?"<>|\s]+', "-", title).strip(" -") or "记录"
    date = datetime.now().strftime("%Y-%m-%d")
    path = os.path.join(feed_dir, f"{date}-{safe}.md")
    ok, err = guard_write(path)
    if not ok:
        return {"success": False, "error": err, "message": "❌ 已拦截：记忆只能写入投喂箱/记忆区"}
    body = f"# {title}\n\n- 时间：{date}\n- 来源：AI 自主学习自动记录\n\n{content}\n"
    if os.path.exists(path):
        with open(path, "a", encoding="utf-8") as f:
            f.write("\n\n---\n\n" + body)
    else:
        with open(path, "w", encoding="utf-8") as f:
            f.write(body)
    return {
        "success": True,
        "path": path,
        "message": f"✅ 已记入投喂箱：{os.path.basename(path)}"
    }


async def _get_download_engine_status(manager):
    """下载引擎状态：任务总数/进行中/完成/取消/按状态统计"""
    from core.database import list_jobs, write_db_async
    from core.database import JOB_DONE, JOB_CANCELLED, JOB_PENDING, JOB_DOWNLOADING, JOB_PAUSED, JOB_WAIT_DL, JOB_SCANNING, JOB_LISTENING
    try:
        jobs = await write_db_async(list_jobs)
    except Exception as e:
        return {"success": False, "error": str(e)}
    total = len(jobs)
    by_status = {}
    for j in jobs:
        s = j.get("status", "unknown")
        by_status[s] = by_status.get(s, 0) + 1
    done = by_status.get(JOB_DONE, 0)
    cancelled = by_status.get(JOB_CANCELLED, 0)
    active = total - done - cancelled
    return {
        "success": True,
        "total": total,
        "active": active,
        "done": done,
        "cancelled": cancelled,
        "by_status": by_status,
        "message": f"共{total}个任务，完成{done}，进行中{active}，取消{cancelled}"
    }


async def _clear_download_tasks(manager):
    """清理已完成+已取消的任务记录（/dl_clear）"""
    from core.database import _db_conn, delete_job, JOB_DONE, JOB_CANCELLED, write_db_async
    try:
        conn = _db_conn()
        try:
            done = conn.execute("SELECT jid FROM jobs WHERE status = ?", (JOB_DONE,)).fetchall()
            cancelled = conn.execute("SELECT jid FROM jobs WHERE status = ?", (JOB_CANCELLED,)).fetchall()
        finally:
            conn.close()
        to_delete = [j[0] for j in done] + [j[0] for j in cancelled]
        n = 0
        for jid in to_delete:
            try:
                await write_db_async(delete_job, jid)
                n += 1
            except Exception as e:
                logger.warning(f"清理任务 #{jid} 失败: {e}")
        return {"success": True, "deleted": n, "message": f"✅ 已清理 {n} 个已完成/已取消任务记录"}
    except Exception as e:
        return {"success": False, "error": str(e)}


async def _get_group_detail(manager, chat_id: int):
    """查询群管理配置详情（/groupinfo）"""
    try:
        from features.gm import gm_db
    except Exception as e:
        return {"success": False, "error": f"gm 插件不可用: {e}"}
    cfg = gm_db.get_group(chat_id)
    if not cfg:
        return {"success": True, "chat_id": chat_id, "found": False,
                "message": f"群 {chat_id} 未在群管理中配置（未启用自动治理）"}
    keys = ["chat_id", "name", "enabled", "mode", "whitelist", "kw_enabled", "kw",
            "perms", "cmds", "sender", "replier", "slow_enabled", "slow_sec", "slow_count",
            "media_enabled", "rename_enabled", "flood_enabled", "flood_sec", "flood_count", "flood_action"]
    info = {k: cfg.get(k) for k in keys if k in cfg}
    return {"success": True, "chat_id": chat_id, "found": True, "config": info}


async def _list_managed_groups(manager):
    """列出所有已配置群管理的群（gm_groups），含启用状态"""
    try:
        from features.gm import gm_db
    except Exception as e:
        return {"success": False, "error": f"gm 插件不可用: {e}"}
    try:
        rows = gm_db.get_all_groups() or []
    except Exception as e:
        return {"success": False, "error": str(e)}
    simple = [{"chat_id": r.get("chat_id"), "name": r.get("name") or "未知", "enabled": bool(r.get("enabled"))}
              for r in rows]
    return {"success": True, "total": len(simple), "groups": simple,
            "message": f"共 {len(simple)} 个已配置群管理" if simple else "暂无已配置的群管理"}


async def _unban_user(manager, chat_id: int, user_id: int):
    """解封用户（/unban）：从指定群移除封禁"""
    try:
        await manager.bot_app.bot.unban_chat_member(chat_id=chat_id, user_id=user_id)
        return {"success": True, "chat_id": chat_id, "user_id": user_id,
                "message": f"✅ 已解封用户 {user_id} 于群 {chat_id}"}
    except Exception as e:
        return {"success": False, "error": str(e), "message": f"❌ 解封失败：{e}"}


async def _delete_all_messages(manager, chat_id: int, user_id: int):
    """删除某用户在群内全部历史消息（/delall，走 MTProto）"""
    try:
        client = manager.mtproto_client.client
        if not await manager.mtproto_client.ensure_ready():
            return {"success": False, "message": "❌ MTProto 未就绪（未登录或连接失败）"}
        cnt = 0
        batch = []
        async for m in client.iter_messages(chat_id, from_user=user_id, limit=2000):
            batch.append(m.id)
            if len(batch) >= 100:
                await client_ops.delete_messages(client, chat_id, batch)
                cnt += len(batch)
                batch = []
        if batch:
            await client_ops.delete_messages(client, chat_id, batch)
            cnt += len(batch)
        return {"success": True, "chat_id": chat_id, "user_id": user_id, "deleted": cnt,
                "message": f"🗑️ 已删除用户 {user_id} 的 {cnt} 条消息"}
    except Exception as e:
        return {"success": False, "error": str(e), "message": f"❌ 删除失败：{e}"}


async def _set_group_config(manager, chat_id: int, config: dict):
    """修改群管理配置（/gm）：读现有配置后合并更新字段，save_group 写回"""
    try:
        from features.gm import gm_db
    except Exception as e:
        return {"success": False, "error": f"gm 插件不可用: {e}"}
    if not isinstance(config, dict) or not config:
        return {"success": False, "message": "config 必须是包含要更新字段的字典"}
    try:
        cfg = gm_db.get_group(chat_id) or {}
    except Exception as e:
        return {"success": False, "error": f"读取群配置失败: {e}"}
    # 合并更新（只更新传入字段）
    cfg["chat_id"] = chat_id
    cfg.update(config)
    try:
        gm_db.save_group(cfg)
        return {"success": True, "chat_id": chat_id,
                "message": f"✅ 群 {chat_id} 配置已更新：{list(config.keys())}"}
    except Exception as e:
        return {"success": False, "error": str(e), "message": f"❌ 更新配置失败：{e}"}


async def _execute_command(manager, command: str, timeout: int = 30):
    """在容器内执行系统命令（/python，管理员级）。完整执行权限，仅可信调试使用"""
    import asyncio
    # [FIX-20261024-C-05] 命令黑名单：禁止破坏性命令
    _lower = command.lower().strip()
    _blocked_patterns = [
        "rm -rf", "rm -r /", "rm -rf /", "shutdown", "reboot", "halt",
        "docker ", "docker.", "mkfs", "fdisk", "dd if=",
        "> /etc/", ">> /etc/", "echo.*> /etc/", "mv.* /etc/", "cp.* /etc/",
        "chmod 777 /", "chown", "passwd", "crontab",
    ]
    for _pat in _blocked_patterns:
        if _pat in _lower:
            return {"success": False, "error": f"安全守卫：命令含禁止操作 '{_pat.strip()}'，已拒绝", "command": command}
    timeout = max(1, min(int(timeout or 30), 120))
    try:
        # [FIX-20261024-C-05] 工作目录限制为 /app
        proc = await asyncio.create_subprocess_shell(
            f"cd /app && ({command})", stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE)
        try:
            out, err = await asyncio.wait_for(proc.communicate(), timeout=timeout)
        except asyncio.TimeoutError:
            try:
                proc.kill()
            except Exception:
                pass
            return {"success": False, "error": f"执行超时（>{timeout}s，已终止）", "command": command}
        out_text = (out or b"").decode("utf-8", "replace")
        err_text = (err or b"").decode("utf-8", "replace")
        return {"success": proc.returncode == 0, "returncode": proc.returncode,
                "command": command, "stdout": out_text[-15000:], "stderr": err_text[-5000:]}
    except Exception as e:
        return {"success": False, "error": str(e), "command": command}


async def _reset_poll(manager, reason: str = ""):
    """重置要命令：强制重建 PTB 轮询（命令链路兜底，无需重启容器）。带 30s 节流。"""
    import time
    try:
        last = getattr(manager, "_last_poll_rebuild", 0.0)
        now = time.monotonic()
        if now - last < 30:
            return {"ok": True, "data": "轮询 30s 内已重建过（冷却中，无需重复触发）"}
        manager._last_poll_rebuild = now
        await manager._force_rebuild_poll()
        return {"ok": True, "data": f"轮询已强制重建（原因: {reason or 'AI调用'}）"}
    except Exception as e:
        return {"ok": False, "error": str(e), "reason": reason}


async def _sc_save_to_favorites(manager, from_chat_id: int, message_id: int, tags_text: str = ""):
    """转存到收藏夹（/sc）"""
    import httpx
    async with httpx.AsyncClient() as client:
        resp = await client.post(
            "http://127.0.0.1:7777/api/devverify/sc_save",
            json={"from_chat_id": from_chat_id, "message_id": message_id, "tags_text": tags_text or ""}
        )
        return resp.json()


async def _get_disk_usage(manager):
    """查看磁盘使用（/disk）"""
    import shutil
    try:
        from core.database import DOWNLOAD_DIR
        candidates = [DOWNLOAD_DIR, "/app", "/"]
    except Exception:
        candidates = ["/app", "/"]
    for p in candidates:
        try:
            u = shutil.disk_usage(p)
            return {"success": True, "path": p,
                    "total_gb": round(u.total / 2 ** 30, 1),
                    "used_gb": round(u.used / 2 ** 30, 1),
                    "free_gb": round(u.free / 2 ** 30, 1),
                    "percent_used": round(u.used / u.total * 100, 1),
                    "message": f"磁盘 {p}: 总 {u.total/2**30:.1f}G，已用 {u.used/2**30:.1f}G，剩余 {u.free/2**30:.1f}G（{u.used/u.total*100:.1f}%）"}
        except Exception:
            continue
    return {"success": False, "error": "无法读取磁盘信息"}


async def _list_admins(manager):
    """列出所有管理员（/admins 只读）：owner + admin"""
    import os
    try:
        from core import permission
        cfg = {"ADMIN_ID": os.environ.get("ADMIN_ID", ""), "ADMIN_LIST": os.environ.get("ADMIN_LIST", "")}
        owners = sorted(permission.get_owners(cfg)) if cfg.get("ADMIN_ID") or cfg.get("ADMIN_LIST") else []
        admins = sorted(permission.get_admins(cfg)) if cfg.get("ADMIN_ID") or cfg.get("ADMIN_LIST") else []
        # 补充 web 权限配置里的 owner/admin（load_perms 内部独立读取）
        owners = sorted(set(owners) | {int(x) for x in (permission.load_perms() or {}).get("owners") or [] if str(x).isdigit()})
        admins = sorted(set(admins) | {int(x) for x in (permission.load_perms() or {}).get("admins") or [] if str(x).isdigit()})
        admins = [x for x in admins if x not in owners]
        return {"success": True, "owners": owners, "admins": admins,
                "message": f"所有者(owner) {len(owners)} 个: {owners}；管理员(admin) {len(admins)} 个: {admins}"}
    except Exception as e:
        return {"success": False, "error": str(e)}


async def _get_autopost_config(manager):
    """查看投稿/自动发布配置（autopost /setgroup）"""
    import os, json
    # [FIX-20261207] 不再硬编码 features/autopost，跟随插件自己的 DATA_FILE（已挪到 data/）
    try:
        import features.autopost.plugin as ap
        path = ap.DATA_FILE
    except Exception:
        root = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
        path = os.path.join(root, "data", "submission_data.json")
    try:
        with open(path, encoding="utf-8") as f:
            data = json.load(f)
        meta = data.get("_meta", {})
        gid = meta.get("GROUP_ID", 0)
        pid = meta.get("PUBLISH_CHANNEL_ID", "")
        return {"success": True,
                "review_group_id": gid, "publish_channel_id": pid,
                "message": f"审稿群(GROUP_ID)={gid if gid else '未设置'}；发布频道(PUBLISH_CHANNEL_ID)={pid if pid else '未设置'}"}
    except FileNotFoundError:
        return {"success": True, "review_group_id": 0, "publish_channel_id": "",
                "message": "投稿数据文件不存在（尚未设置审稿群/发布频道），可用 /setgroup sg 和 /setgroup fs 设置"}
    except Exception as e:
        return {"success": False, "error": str(e)}


async def _create_favorite_download(manager, filter: str = "all"):
    """从收藏夹(Saved Messages)创建下载任务（/dl me）"""
    import httpx
    flt = (filter or "all").strip().lower()
    if flt not in ("all", "video", "photo"):
        flt = "all"
    async with httpx.AsyncClient() as client:
        resp = await client.post(
            "http://127.0.0.1:7777/api/download_by_link",
            json={"url": "me", "filter": flt, "aggregate": True, "skip_dup": False}
        )
        return resp.json()


# ===================== digest（投喂箱吃透）工具 =====================
async def _digest_feed_list(manager):
    """列出未消化投喂文件（digest 待办）"""
    from .memory_store import list_undigested
    items = list_undigested()
    if not items:
        return {"success": True, "message": "投喂箱已全部消化，无待办", "items": []}
    return {"success": True, "message": f"未消化 {len(items)} 条投喂", "items": items}


async def _read_feed_section(manager, file, keyword=None, max_chars=1500):
    """回溯核对：读投喂箱某文件某段原文"""
    from .memory_store import read_feed_section as _r
    return _r(file, keyword=keyword, max_chars=max_chars)


async def _mark_feed_digested(manager, file):
    """标记投喂文件已消化（吃透沉淀后调用）"""
    from .memory_store import mark_digested
    return mark_digested(file)


# ===================== 目录式日记（ai_memory）工具 =====================
async def _list_memory_index(manager):
    """看日记目录索引（知识库分类+编号、变更日志，附摘要）"""
    from .memory_store import list_memory_index, _index_to_text
    idx = list_memory_index()
    return {"success": True, "index": idx, "text": _index_to_text(idx)}


async def _read_knowledge_file(manager, file, max_chars=1500):
    """读 ai_memory 内某知识/变更文件（定位后点开）"""
    from .memory_store import read_knowledge_file as _r
    return _r(file, max_chars=max_chars)


async def _write_note(manager, category, title, content="", source=None):
    """写日记知识：按分类文件夹+编号自动建文件（写守卫：只能写 ai_memory）"""
    from .memory_store import write_note_to_dir
    return write_note_to_dir(category, title, content=content, source=source or "")


async def _record_change_log(manager, files, reason="", detail=""):
    """记项目改动到 变更日志/（写守卫：只能写 ai_memory）"""
    from .memory_store import append_change_log
    return append_change_log(files, reason=reason, detail=detail)


async def _get_chat_messages(manager, chat_id: int, limit: int = 20):
    """读取指定群/用户/频道的最近消息记录（对应 web 读群消息接口，MTProto）"""
    import httpx
    try:
        limit = max(1, min(int(limit or 20), 50))
    except (TypeError, ValueError):
        limit = 20
    try:
        async with httpx.AsyncClient(timeout=10) as client:
            resp = await client.get(
                "http://127.0.0.1:7777/api/devverify/chat/messages",
                params={"chat_id": chat_id, "limit": limit},
            )
        return resp.json()
    except Exception as e:
        return {"ok": False, "error": str(e)}


# ============ 插件全生命周期流水线（2026-12-05 新增）============
# 背景：老链路是断的——create_tmp_plugin 只写文件不登记 config.json，
# 扫描器只加载白名单里的插件，reload 又把结果丢掉永远报成功。
# 这里把 写→登记→热重载→验证→回滚/删除 打通，并暴露 bot 域内的查询/操作工具。

def _tmp_root() -> str:
    import os
    return os.environ.get("OPENBOT_TMP_PLUGINS", "/app/tmp_plugins")


def _read_tmp_cfg(root: str) -> dict:
    import json, os
    cfg_path = os.path.join(root, "config.json")
    cfg = {"enabled_plugins": []}
    if os.path.isfile(cfg_path):
        try:
            with open(cfg_path, "r", encoding="utf-8") as f:
                data = json.load(f)
            if isinstance(data, dict):
                cfg.update(data)
        except Exception:
            pass
    if not isinstance(cfg.get("enabled_plugins"), list):
        cfg["enabled_plugins"] = []
    return cfg


def _write_tmp_cfg(root: str, cfg: dict):
    import json, os
    from features.devverify.path_guard import guard_write
    path = os.path.join(root, "config.json")
    ok, err = guard_write(path)
    if not ok:
        return False, err
    os.makedirs(root, exist_ok=True)
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(cfg, f, ensure_ascii=False, indent=2)
    os.replace(tmp, path)
    return True, ""


def _extract_commands(code: str) -> list:
    """静态抠出 plugin.py 里 CommandHandler("/xxx") 的命令名"""
    import re
    cmds = []
    for m in re.finditer(r"CommandHandler\(\s*[\[\(]?\s*[\"']([^\"']+)[\"']", code or ""):
        for part in m.group(1).replace(",", " ").split():
            c = "/" + part.strip().lstrip("/").lower()
            if c not in cmds:
                cmds.append(c)
    return cmds


def _registered_commands() -> set:
    """当前运行中真实挂载的命令集合（去掉斜杠、小写）"""
    from core.command_registry import get_handlers, get_system_handlers
    out = set()
    for h in list(get_handlers()) + list(get_system_handlers()):
        for c in getattr(h, "commands", None) or []:
            out.add(str(c).lstrip("/").lower())
    return out


async def _reload_and_report(manager) -> list:
    """热重载并返回逐项结果（不再无脑报成功）"""
    from core import plugin_scanner
    plugin_scanner.load_plugins(manager)
    return list(getattr(plugin_scanner, "LAST_RESULTS", []) or [])


def _purge_plugin_modules(name: str):
    import sys
    for k in list(sys.modules.keys()):
        if k == f"tmp_plugins.{name}.plugin" or k.startswith(f"tmp_plugins.{name}."):
            sys.modules.pop(k, None)


def _summarize_results(results: list, limit: int = 60) -> dict:
    # [FIX-20261214-ST1] 成败改走 outcome_of()
    from core.plugin_scanner import outcome_of
    ok = [r for r in results if outcome_of(r) == "success"]
    bad = [r for r in results if outcome_of(r) == "failed"]
    return {
        "total": len(results),
        "loaded": len(ok),
        "problem": [{"name": r.get("name"), "status": r.get("status")} for r in bad[:limit]],
    }


async def _sync_menu(manager) -> int:
    """热同步 Telegram 的 / 命令菜单（临时插件装了新命令后必须调，否则 / 列表看不到）"""
    try:
        from core.command_registry import sync_command_menu
        app = getattr(manager, "bot_app", None) or getattr(manager, "app", None)
        if app is None:
            return 0
        return await sync_command_menu(app)
    except Exception:
        return 0


def _wrap_body(command: str, body: str) -> str:
    """把「handler 内部逻辑」包成合法临时插件：imports + register + CommandHandler 全由框架写"""
    raw = (body or "").strip("\n")
    lines = raw.splitlines() or ["await update.message.reply_text('ok')"]
    indented = "\n".join(("    " + ln) if ln.strip() else "" for ln in lines)
    return (
        "# -*- coding: utf-8 -*-\n"
        "from core.command_registry import register_handler\n"
        "from telegram.ext import CommandHandler\n\n\n"
        "async def _handler(update, context):\n"
        "    import datetime, time, random, json, re, asyncio\n"
        + indented + "\n\n\n"
        "def register(manager):\n"
        f"    register_handler(CommandHandler('{command}', _handler), __name__)\n"
    )


async def _deploy_plugin(manager, plugin_name: str, code: str = "", command: str = "", body: str = "", description: str = ""):
    """写插件 → 编译校验 → 登记启用 → 热重载 → 校验命令 → 失败回滚"""
    import os, re, sys, shutil, py_compile
    from features.devverify.path_guard import guard_write

    name = (plugin_name or "").strip()
    if not re.match(r"^[A-Za-z0-9][A-Za-z0-9_\-]{0,39}$", name):
        return {"success": False, "message": "❌ 插件名只能用字母数字下划线短横线（1-40位）"}
    if (command or "").strip() and (body or "").strip():
        _cmd = command.strip().lower().lstrip("/")
        if not re.match(r"^[a-z0-9_]{1,32}$", _cmd):
            return {"success": False, "message": "❌ 命令名只能小写字母数字下划线，如 zztime"}
        code = _wrap_body(_cmd, body)
        _mode = "包裹模式（框架已生成 import/register/CommandHandler，只用写回复逻辑）"
    else:
        _mode = "整份代码模式"

    if len(code or "") > 60000:
        return {"success": False, "message": "❌ 代码超长（>60KB），请精简"}
    if "def register" not in (code or ""):
        return {"success": False, "stage": "api",
                "message": ("❌ 代码里没有 register(manager) 入口，扫描器不会加载它。\n"
                            "正确骨架（照抄改命令名）：\n"
                            "from core.command_registry import register_handler\n"
                            "from telegram.ext import CommandHandler\n\n"
                            "async def zztime(update, context):\n"
                            "    await update.message.reply_text('hi')\n\n"
                            "def register(manager):\n"
                            "    register_handler(CommandHandler('zztime', zztime), __name__)")}
    _bad = [b for b in ("devverify.plugins", "devverify.handlers", "devverify.",
                        "import devverify", "manager.register_command",
                        "manager.register_handler", "manager.add_handler",
                        "pyrogram", "app.add_handler",
                        "@app.on_command", "BasePlugin")
            if b in (code or "")]
    if _bad:
        return {"success": False, "stage": "api", "bad_api": _bad,
                "message": ("❌ 代码用了本项目不存在的 API：" + "、".join(_bad) + "。\n"
                            "临时插件只有一种写法，照抄改命令名再调一次：\n"
                            "from core.command_registry import register_handler\n"
                            "from telegram.ext import CommandHandler\n\n"
                            "async def zztime(update, context):\n"
                            "    await update.message.reply_text('hi')\n\n"
                            "def register(manager):\n"
                            "    register_handler(CommandHandler('zztime', zztime), __name__)")}

    root = _tmp_root()
    pdir = os.path.join(root, name)
    fpath = os.path.join(pdir, "plugin.py")
    ok, err = guard_write(fpath)
    if not ok:
        return {"success": False, "error": err, "message": f"❌ 已拦截：{err}"}

    os.makedirs(pdir, exist_ok=True)
    backup = fpath + ".bak"
    had_old = os.path.isfile(fpath)
    if had_old:
        shutil.copy2(fpath, backup)

    with open(fpath, "w", encoding="utf-8") as f:
        f.write(code)

    # 语法编译（ast 之外再过一遍字节码编译，能抓更细的问题）
    try:
        py_compile.compile(fpath, doraise=True)
    except py_compile.PyCompileError as e:
        if had_old:
            shutil.copy2(backup, fpath)
        else:
            try:
                os.remove(fpath)
            except Exception:
                pass
        return {"success": False, "stage": "compile",
                "message": f"❌ 语法/编译错误，已回滚：{e}"}

    cmds = _extract_commands(code)

    cfg = _read_tmp_cfg(root)
    already = name in cfg["enabled_plugins"]
    if not already:
        cfg["enabled_plugins"].append(name)
    wok, werr = _write_tmp_cfg(root, cfg)
    if not wok:
        return {"success": False, "stage": "register", "error": werr,
                "message": f"❌ 登记启用失败：{werr}"}

    _purge_plugin_modules(name)
    results = await _reload_and_report(manager)
    await _sync_menu(manager)
    entry = next((r for r in results if r.get("name") == f"tmp/{name}"), None)
    status = (entry or {}).get("status", "未出现在加载结果")

    # [FIX-20261214-ST1] 成败改走 outcome_of()（原来只认 status 前缀 ✅）
    from core.plugin_scanner import outcome_of
    if entry is None or outcome_of(entry) == "failed":
        # 回滚：有旧文件恢复旧文件，没旧文件删掉并撤登记
        if had_old:
            shutil.copy2(backup, fpath)
        else:
            try:
                os.remove(fpath)
                os.rmdir(pdir)
            except Exception:
                pass
        if not already:
            cfg2 = _read_tmp_cfg(root)
            if name in cfg2["enabled_plugins"]:
                cfg2["enabled_plugins"].remove(name)
                _write_tmp_cfg(root, cfg2)
        _purge_plugin_modules(name)
        await _reload_and_report(manager)
        return {"success": False, "stage": "load", "status": status,
                "message": f"❌ 插件加载失败（{status}），已回滚。看 get_plugin_logs 找原因",
                "reload": _summarize_results(results)}

    reg = _registered_commands()
    hit = [c for c in cmds if c.lstrip('/').lower() in reg]
    miss = [c for c in cmds if c.lstrip('/').lower() not in reg]

    # 写 help.txt：Telegram 的 / 菜单是从 help.txt 构建的，不写就搜不到这个命令
    menu_n = 0
    try:
        hfile = os.path.join(pdir, "help.txt")
        _desc = (description or f"临时插件 {name} 的命令").strip()[:200]
        lines = [f"/{c.lstrip('/')} - {_desc}" for c in cmds]
        if lines:
            with open(hfile, "w", encoding="utf-8") as f:
                f.write("\n".join(lines) + "\n")
        menu_n = await _sync_menu(manager)
    except Exception:
        pass

    try:
        await _record_change_log(manager, [f"tmp_plugins/{name}/plugin.py"],
                                 reason=f"AI 部署临时插件 {name}",
                                 detail=f"命令：{', '.join(cmds) or '静态未识别'}")
    except Exception:
        pass

    return {
        "success": True,
        "plugin": name,
        "mode": _mode,
        "status": status,
        "commands_declared": cmds,
        "commands_live": hit,
        "commands_missing": miss,
        "menu_commands": menu_n,
        "in_slash_menu": bool(menu_n),
        "path": fpath,
        "message": (f"✅ 插件 {name} 已部署并生效，命令：{', '.join(hit) or '（未识别到命令）'}"
                    + (f"；⚠️ 未挂载：{', '.join(miss)}（检查是不是直接 app.add_handler，"
                       "插件必须用 core.command_registry.register_handler）" if miss else "")),
        "reload": _summarize_results(results),
    }


async def _delete_plugin(manager, plugin_name: str, confirm: bool = False):
    """删插件：目录 + 启用登记 + 模块缓存，全部清掉后热重载并验证命令消失"""
    import os, shutil
    name = (plugin_name or "").strip()
    if not name or "/" in name or ".." in name:
        return {"success": False, "message": "❌ 插件名不合法"}
    if not confirm:
        return {"success": False, "need_confirm": True,
                "message": f"⚠️ 删除 {name} 不可恢复，确认请带 confirm=true 再调一次"}

    root = _tmp_root()
    pdir = os.path.join(root, name)
    if not os.path.isdir(pdir):
        return {"success": False, "message": f"❌ 临时插件 {name} 不存在"}

    before = _registered_commands()
    shutil.rmtree(pdir, ignore_errors=True)

    cfg = _read_tmp_cfg(root)
    if name in cfg["enabled_plugins"]:
        cfg["enabled_plugins"].remove(name)
        _write_tmp_cfg(root, cfg)

    _purge_plugin_modules(name)
    results = await _reload_and_report(manager)
    await _sync_menu(manager)
    after = _registered_commands()
    gone = sorted(before - after)

    try:
        await _record_change_log(manager, [f"tmp_plugins/{name}"],
                                 reason=f"AI 删除临时插件 {name}", detail="")
    except Exception:
        pass

    return {"success": True, "plugin": name, "removed_dir": pdir,
            "commands_gone": ["/" + c for c in gone],
            "reload": _summarize_results(results),
            "message": f"🗑️ 插件 {name} 已删除，命令消失：{', '.join('/' + c for c in gone) or '（无）'}"}


async def _set_plugin_enabled(manager, plugin_name: str, enabled: bool):
    """启用/停用临时插件（保留文件）"""
    import os
    name = (plugin_name or "").strip()
    root = _tmp_root()
    pdir = os.path.join(root, name)
    if not os.path.isdir(pdir):
        return {"success": False, "message": f"❌ 临时插件 {name} 不存在"}
    cfg = _read_tmp_cfg(root)
    cur = name in cfg["enabled_plugins"]
    if enabled and not cur:
        cfg["enabled_plugins"].append(name)
    elif not enabled and cur:
        cfg["enabled_plugins"].remove(name)
    else:
        return {"success": True, "plugin": name, "enabled": cur, "message": f"ℹ️ 插件 {name} 本来{'启用' if cur else '停用'}中"}
    ok, err = _write_tmp_cfg(root, cfg)
    if not ok:
        return {"success": False, "error": err}
    _purge_plugin_modules(name)
    results = await _reload_and_report(manager)
    entry = next((r for r in results if r.get("name") == f"tmp/{name}"), None)
    return {"success": True, "plugin": name, "enabled": enabled,
            "status": (entry or {}).get("status", "已停用（不在加载列表）"),
            "message": f"✅ 插件 {name} 已{'启用' if enabled else '停用'}"}


async def _get_plugin_template(manager):
    """给 AI 一份能直接跑的临时插件骨架"""
    tpl = '''# -*- coding: utf-8 -*-
"""临时插件骨架：部署后可用 /hello 测试
注意：必须用 core.command_registry.register_handler 注册，
直接 manager.bot_app.add_handler 不会进命令表，热重载后也查不到。
"""
from telegram import Update
from telegram.ext import ContextTypes, CommandHandler

from core.command_registry import register_handler

HELP_TEXT = "/hello - 测试插件是否在线"


async def cmd_hello(update: Update, context: ContextTypes.DEFAULT_TYPE):
    await update.effective_message.reply_text("👋 插件在跑")


def register(manager):
    """扫描器入口：注册到统一命令表"""
    handler = CommandHandler("hello", cmd_hello)
    register_handler(handler, __name__)
'''
    return {"success": True, "file_name": "plugin.py", "code": tpl,
            "notes": ["目录名=插件名，文件名固定 plugin.py",
                      "必须有 register(manager)",
                      "命令用 CommandHandler，deploy_plugin 会自动抠出来验收"]}


async def _check_command(manager, command: str):
    """检查命令是否真的挂在运行中的 handlers 上"""
    c = (command or "").strip().lstrip("/").lower()
    if not c:
        return {"success": False, "message": "❌ 要给命令名，如 ping"}
    reg = _registered_commands()
    live = c in reg
    return {"command": "/" + c, "registered": live,
            "message": f"{'✅' if live else '❌'} /{c} {'已注册' if live else '未注册'}（共 {len(reg)} 条命令在线）"}


async def _get_plugin_detail(manager, plugin_name: str):
    import os
    name = (plugin_name or "").strip()
    root = _tmp_root()
    pdir = os.path.join(root, name)
    if not os.path.isdir(pdir):
        return {"success": False, "message": f"❌ 临时插件 {name} 不存在"}
    cfg = _read_tmp_cfg(root)
    files = []
    for fn in sorted(os.listdir(pdir)):
        fp = os.path.join(pdir, fn)
        files.append({"name": fn, "size": os.path.getsize(fp) if os.path.isfile(fp) else None})
    src = ""
    fp = os.path.join(pdir, "plugin.py")
    if os.path.isfile(fp):
        with open(fp, "r", encoding="utf-8", errors="replace") as f:
            src = f.read(6000)
    return {"success": True, "plugin": name, "enabled": name in cfg["enabled_plugins"],
            "files": files, "commands_in_source": _extract_commands(src),
            "source_head": src}


async def _get_plugin_logs(manager, plugin_name: str, lines: int = 50):
    """按插件名过滤最近日志"""
    import os
    name = (plugin_name or "").strip()
    try:
        lines = max(5, min(int(lines or 50), 200))
    except (TypeError, ValueError):
        lines = 50
    log_dir = "/app/logs"
    if not os.path.isdir(log_dir):
        return {"success": False, "message": "❌ /app/logs 未挂载"}
    cands = []
    for fn in os.listdir(log_dir):
        fp = os.path.join(log_dir, fn)
        if os.path.isfile(fp):
            cands.append((os.path.getmtime(fp), fp))
    cands.sort(reverse=True)
    hits = []
    for _, fp in cands[:8]:
        try:
            with open(fp, "r", encoding="utf-8", errors="replace") as f:
                tail = f.readlines()[-4000:]
        except Exception:
            continue
        for ln in tail:
            if name and name.lower() in ln.lower():
                hits.append(ln.rstrip())
    return {"success": True, "plugin": name, "matched": len(hits),
            "lines": hits[-lines:] if hits else [],
            "message": f"{'找到' if hits else '没找到'} {name} 的日志行"}


async def _get_tunnel_status(manager):
    """隧道状态（/clweb）"""
    import os, httpx
    base = os.environ.get("TUNNEL_API_URL", "http://openbot-tunnel:1314").rstrip("/")
    headers = {}
    try:
        from features.tunnel.plugin import _auth_headers
        headers = _auth_headers()
    except Exception:
        pass
    try:
        async with httpx.AsyncClient(timeout=8, trust_env=False) as c:
            r = await c.get(f"{base}/status", headers=headers)
        try:
            data = r.json()
        except Exception:
            data = {"raw": r.text[:2000]}
        return {"success": r.status_code == 200, "endpoint": f"{base}/status",
                "http_status": r.status_code, "data": data}
    except Exception as e:
        return {"success": False, "endpoint": f"{base}/status", "error": str(e),
                "message": f"❌ 隧道接口不可达：{e}"}


async def _get_group_members(manager, chat_id: int, limit: int = 50):
    """群人数 + 管理员名单"""
    try:
        limit = max(1, min(int(limit or 50), 200))
    except (TypeError, ValueError):
        limit = 50
    try:
        bot = manager.bot_app.bot
        count = await bot.get_chat_member_count(chat_id)
        admins = await bot.get_chat_administrators(chat_id)
        rows = []
        for m in admins[:limit]:
            u = m.user
            rows.append({"user_id": u.id, "name": u.full_name,
                         "username": u.username, "status": str(m.status)})
        return {"success": True, "chat_id": chat_id, "member_count": count,
                "admin_count": len(admins), "admins": rows}
    except Exception as e:
        return {"success": False, "chat_id": chat_id, "error": str(e),
                "message": f"❌ 查群成员失败：{e}"}


async def _get_permission_matrix(manager, command: str = ""):
    """权限矩阵：owners/admins + 每命令谁能用"""
    try:
        from core.permission import load_perms
        perms = load_perms() or {}
        owners = perms.get("owners", [])
        admins = perms.get("admins", [])
        cmds = perms.get("cmds", {}) or {}
        if command:
            c = "/" + command.strip().lstrip("/")
            return {"success": True, "owners": owners, "admins": admins,
                    "command": c, "rule": cmds.get(c)}
        return {"success": True, "owners": owners, "admins": admins,
                "command_count": len(cmds), "commands": cmds}
    except Exception as e:
        return {"success": False, "error": str(e)}


async def _get_download_queue(manager, limit: int = 15):
    """下载队列明细（不是只给总数）"""
    try:
        limit = max(1, min(int(limit or 15), 100))
    except (TypeError, ValueError):
        limit = 15
    try:
        from core.database import list_jobs, write_db_async
        jobs = await write_db_async(list_jobs)
    except Exception as e:
        return {"success": False, "error": str(e)}
    order = {"downloading": 0, "wait_dl": 1, "scanning": 2, "pending": 3, "listening": 4, "paused": 5}
    active = [j for j in jobs if j.get("status") not in ("done", "cancelled")]
    active.sort(key=lambda j: order.get(j.get("status"), 9))
    rows = [{"job_id": j.get("job_id") or j.get("id"), "title": (j.get("title") or "")[:60],
             "status": j.get("status"), "progress": j.get("progress")} for j in active[:limit]]
    return {"success": True, "total": len(jobs), "active": len(active), "jobs": rows}


async def _ban_user(manager, chat_id: int, user_id: int):
    """封禁（/ban）"""
    try:
        await manager.bot_app.bot.ban_chat_member(chat_id=chat_id, user_id=user_id)
        return {"success": True, "message": f"🚫 已封禁 {user_id}（群 {chat_id}）"}
    except Exception as e:
        return {"success": False, "error": str(e), "message": f"❌ 封禁失败：{e}"}


async def _mute_user(manager, chat_id: int, user_id: int, minutes: int = 10):
    """禁言 N 分钟"""
    from datetime import datetime, timedelta
    from telegram import ChatPermissions
    try:
        minutes = max(1, min(int(minutes or 10), 10080))
    except (TypeError, ValueError):
        minutes = 10
    try:
        until = datetime.now() + timedelta(minutes=minutes)
        await manager.bot_app.bot.restrict_chat_member(
            chat_id=chat_id, user_id=user_id,
            permissions=ChatPermissions(can_send_messages=False),
            until_date=until,
        )
        return {"success": True, "message": f"🔇 已禁言 {user_id} {minutes} 分钟"}
    except Exception as e:
        return {"success": False, "error": str(e), "message": f"❌ 禁言失败：{e}"}


async def _add_admin(manager, user_id: int):
    """加普通管理员（/add_admin）"""
    try:
        from core.permission import load_perms, save_perms
        cfg = getattr(manager, "config", None)
        perms = load_perms() or {}
        owners = list(perms.get("owners", []))
        admins = [int(x) for x in perms.get("admins", [])]
        uid = int(user_id)
        if uid in owners:
            return {"success": False, "message": f"ℹ️ {uid} 已是 owner"}
        if uid in admins:
            return {"success": True, "message": f"ℹ️ {uid} 已是管理员"}
        admins.append(uid)
        save_perms(owners, admins, perms.get("cmds", {}))
        return {"success": True, "user_id": uid, "admin_count": len(admins),
                "message": f"✅ 已添加管理员 {uid}"}
    except Exception as e:
        return {"success": False, "error": str(e), "message": f"❌ 添加管理员失败：{e}"}


async def _remove_admin(manager, user_id: int):
    """撤普通管理员（/remove_admin）"""
    try:
        from core.permission import load_perms, save_perms
        perms = load_perms() or {}
        owners = list(perms.get("owners", []))
        admins = [int(x) for x in perms.get("admins", [])]
        uid = int(user_id)
        if uid in owners:
            return {"success": False, "message": f"❌ {uid} 是 owner，必须先在 .env 改，不能从这里撤"}
        if uid not in admins:
            return {"success": True, "message": f"ℹ️ {uid} 本来就不是管理员"}
        admins.remove(uid)
        save_perms(owners, admins, perms.get("cmds", {}))
        return {"success": True, "user_id": uid, "admin_count": len(admins),
                "message": f"✅ 已撤销管理员 {uid}"}
    except Exception as e:
        return {"success": False, "error": str(e), "message": f"❌ 撤销管理员失败：{e}"}


async def _set_autopost_config(manager, review_group_id: int = 0, publish_channel_id: int = 0):
    """投稿审稿群/发布频道（/setgroup sg|fs）"""
    import os, json
    try:
        import features.autopost.plugin as ap
    except Exception as e:
        return {"success": False, "message": f"❌ 投稿插件未加载：{e}"}
    data_file = getattr(ap, "DATA_FILE", None)
    if not data_file:
        return {"success": False, "message": "❌ 找不到投稿配置文件"}
    try:
        data = {}
        if os.path.isfile(data_file):
            with open(data_file, "r", encoding="utf-8") as f:
                data = json.load(f) or {}
        meta = data.get("_meta") or {}
        changed = []
        if review_group_id:
            meta["GROUP_ID"] = int(review_group_id)
            ap.GROUP_ID = int(review_group_id)
            changed.append(f"审稿群={review_group_id}")
        if publish_channel_id:
            meta["PUBLISH_CHANNEL_ID"] = int(publish_channel_id)
            ap.PUBLISH_CHANNEL_ID = int(publish_channel_id)
            changed.append(f"发布频道={publish_channel_id}")
        if not changed:
            return {"success": True, "meta": meta, "message": "ℹ️ 没传新值，未改动"}
        data["_meta"] = meta
        tmp = data_file + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(data, f, ensure_ascii=False, indent=2)
        os.replace(tmp, data_file)
        return {"success": True, "meta": meta, "message": "✅ 已更新：" + "，".join(changed)}
    except Exception as e:
        return {"success": False, "error": str(e), "message": f"❌ 写投稿配置失败：{e}"}


async def _set_group_profile(manager, chat_id: int, title: str = "", description: str = ""):
    """改群名/群简介"""
    ok = []
    try:
        bot = manager.bot_app.bot
        if title:
            await bot.set_chat_title(chat_id=chat_id, title=title[:128])
            ok.append("群名")
        if description:
            await bot.set_chat_description(chat_id=chat_id, description=description[:255])
            ok.append("群简介")
        if not ok:
            return {"success": False, "message": "❌ title 和 description 都没传"}
        return {"success": True, "chat_id": chat_id, "message": "✅ 已修改：" + "、".join(ok)}
    except Exception as e:
        return {"success": False, "error": str(e), "message": f"❌ 修改群资料失败：{e}"}


# 工具函数字典
def get_tool_functions(manager):
    return {
        "get_group_list": lambda **kw: _get_group_list(manager, **kw),
        "get_download_tasks": lambda **kw: _get_download_tasks(manager, **kw),
        "create_download_by_link": lambda **kw: _create_download_by_link(manager, **kw),
        "send_message": lambda **kw: _send_message(manager, **kw),
        "scan_group_stat": lambda **kw: _scan_group_stat(manager, **kw),
        "get_promote_configs": lambda **kw: _get_promote_configs(manager, **kw),
        "get_bot_status": lambda **kw: _get_bot_status(manager, **kw),
        "get_current_time": lambda **kw: _get_current_time(manager, **kw),
        "list_tmp_plugins": lambda **kw: _list_tmp_plugins(manager, **kw),
        "create_tmp_plugin": lambda **kw: _create_tmp_plugin(manager, **kw),
        "create_chat": lambda **kw: _create_chat(manager, **kw),
        "remove_user": lambda **kw: _remove_user(manager, **kw),
        "add_user": lambda **kw: _add_user(manager, **kw),
        "get_recent_logs": lambda **kw: _get_recent_logs(manager, **kw),
        "get_project_capabilities": lambda **kw: _get_project_capabilities(manager, **kw),
        "scan_capabilities": lambda **kw: _scan_capabilities(manager, **kw),
        "download_stop": lambda **kw: _download_stop(manager, **kw),
        "download_continue": lambda **kw: _download_continue(manager, **kw),
        "download_delete": lambda **kw: _download_delete(manager, **kw),
        "mtproto_status": lambda **kw: _mtproto_status(manager, **kw),
        "read_project_file": lambda **kw: _read_project_file(manager, **kw),
        "http_get": lambda **kw: _http_get(manager, **kw),
        "reload_plugins": lambda **kw: _reload_plugins(manager, **kw),
        "record_memory_note": lambda **kw: _record_memory_note(manager, **kw),
        "get_download_engine_status": lambda **kw: _get_download_engine_status(manager, **kw),
        "clear_download_tasks": lambda **kw: _clear_download_tasks(manager, **kw),
        "get_group_detail": lambda **kw: _get_group_detail(manager, **kw),
        "unban_user": lambda **kw: _unban_user(manager, **kw),
        "delete_all_messages": lambda **kw: _delete_all_messages(manager, **kw),
        "set_group_config": lambda **kw: _set_group_config(manager, **kw),
        "list_managed_groups": lambda **kw: _list_managed_groups(manager, **kw),
        "execute_command": lambda **kw: _execute_command(manager, **kw),
        "reset_poll": lambda **kw: _reset_poll(manager, **kw),
        "sc_save_to_favorites": lambda **kw: _sc_save_to_favorites(manager, **kw),
        "get_disk_usage": lambda **kw: _get_disk_usage(manager, **kw),
        "list_admins": lambda **kw: _list_admins(manager, **kw),
        "get_autopost_config": lambda **kw: _get_autopost_config(manager, **kw),
        "create_favorite_download": lambda **kw: _create_favorite_download(manager, **kw),
        "digest_feed_list": lambda **kw: _digest_feed_list(manager, **kw),
        "read_feed_section": lambda **kw: _read_feed_section(manager, **kw),
        "mark_feed_digested": lambda **kw: _mark_feed_digested(manager, **kw),
        "list_memory_index": lambda **kw: _list_memory_index(manager, **kw),
        "read_knowledge_file": lambda **kw: _read_knowledge_file(manager, **kw),
        "write_note": lambda **kw: _write_note(manager, **kw),
        "record_change_log": lambda **kw: _record_change_log(manager, **kw),
        "get_chat_messages": lambda **kw: _get_chat_messages(manager, **kw),
        # ===== 插件全生命周期 =====
        "deploy_plugin": lambda **kw: _deploy_plugin(manager, **kw),
        "delete_plugin": lambda **kw: _delete_plugin(manager, **kw),
        "set_plugin_enabled": lambda **kw: _set_plugin_enabled(manager, **kw),
        "get_plugin_template": lambda **kw: _get_plugin_template(manager, **kw),
        "check_command": lambda **kw: _check_command(manager, **kw),
        "get_plugin_detail": lambda **kw: _get_plugin_detail(manager, **kw),
        "get_plugin_logs": lambda **kw: _get_plugin_logs(manager, **kw),
        # ===== bot 域查询 =====
        "get_tunnel_status": lambda **kw: _get_tunnel_status(manager, **kw),
        "get_group_members": lambda **kw: _get_group_members(manager, **kw),
        "get_permission_matrix": lambda **kw: _get_permission_matrix(manager, **kw),
        "get_download_queue": lambda **kw: _get_download_queue(manager, **kw),
        # ===== bot 域操作 =====
        "ban_user": lambda **kw: _ban_user(manager, **kw),
        "mute_user": lambda **kw: _mute_user(manager, **kw),
        "add_admin": lambda **kw: _add_admin(manager, **kw),
        "remove_admin": lambda **kw: _remove_admin(manager, **kw),
        "set_autopost_config": lambda **kw: _set_autopost_config(manager, **kw),
        "set_group_profile": lambda **kw: _set_group_profile(manager, **kw)
    }
