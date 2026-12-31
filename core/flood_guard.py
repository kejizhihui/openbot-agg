# openbot\core\flood_guard.py
"""
自适应分块阶梯 v5 —— 按「文件」管，不按 DC 管；每次升降都留痕（给详情页看）

实测基线（2026-12-30，账户1）：
  1 个文件 × 4 块 × 单块不限速 = 13.7 ~ 14.7 MB/s（任务 #1 196MB/14.3s，任务 #2 84 个文件逐个下）
  → 4 块是正常基线；往上加只是顺风时多拿一点，顶到 8 块反而会被服务端罚站
  （v5 起默认上限 DL_ADAPT_MAX_PARTS=4，要更高自己调）

闸只做四件事：
  1) 起步 DL_CHUNK_PARTS(4) 块；连续 DL_ADAPT_UP_BLOCKS 块顺畅 → +1 块（1 块 1 块地加）
  2) 撞墙 → 该文件档位 -1 块（1 块 1 块地减），只影响这个文件；同一轮撞墙风暴 2s 内只罚一次
  3) 已降到 1 块还撞 → 这个文件歇 DL_FLOOD_REST_SEC 秒再继续
  4) 撞墙先按服务端给的秒数给「整个账号」静默，让等就等满，绝不提前再冲
撞墙冷却按文件记，没有"全站槽位"，不会把其它文件一起冻住。

v5 新增（只为可观测，不改闸的行为）：
  - 每个文件记 flood/rest 次数、累计被静默秒数、档位变更时刻
  - 每个文件留最近 40 条升降档事件（时间 + 一句话 → 详情页直接渲染）
  - gate() 的等待日志打「真实剩余秒数」，不再把 600s 冷却写成 300s
"""
import asyncio
import json
import logging
import os
import random
import time
from collections import deque

logger = logging.getLogger(__name__)

# 每个文件留多少条事件给界面看（后端环形，超了丢最老的）
EVENTS_KEEP = 40

# 「忽略撞墙」按任务记，落盘，重启不丢（用户明确要某个任务一直下到完）
IGNORE_PATH = os.environ.get("POSE_IGNORE_PATH") or "/app/data/pose_ignore.json"


def _hhmmss(ts):
    try:
        return time.strftime("%H:%M:%S", time.localtime(ts))
    except Exception:
        return ""


class FloodGuard:
    def __init__(self):
        self.enabled = True            # 总开关（关=退回旧行为：各块自己退避）
        self.adapt = True              # 自适应开关（关=固定分块数）
        self.max_wait = 300.0          # 单次撞墙冷却上限（秒）
        self.up_blocks = 30            # 连续多少块顺畅才升 1 块
        self.lock_sec = 600.0          # 升级后多久内再撞 → 锁死该级，防来回抖
        self.rest_sec = 600.0          # 1 块仍撞时的休息时长
        self.max_parts = 4             # 分段上限（单个文件最多几条流，v5 默认 4）
        # [v4-20261230] 账号级静默：撞墙后整个账号（这个容器）停发新 GetFile，
        #   等满服务端给的秒数再放行。不是提前限速，是"服务端让等就等"。
        self.quiet_min = 10.0          # 静默下限（服务端给的秒数太小也至少等这么久）
        self._quiet_until = 0.0        # 账号级静默截止时间（绝对时刻，只增不减）
        self._quiet_at = 0.0           # 上次记静默的时间（防同一次风暴重复刷屏）

        self._level = {}        # key(文件) -> 当前允许的在途请求数
        self._cap = {}          # key(文件) -> 该文件的分段上限
        self._good = {}         # key(文件) -> 连续成功块数
        self._cool = {}         # key(文件) -> 冷却到什么时候
        self._inflight = {}     # key(文件) -> 当前在途请求数
        self._lock_ceiling = {} # key(文件) -> 锁死的最高档
        self._watch_until = {}  # key(文件) -> 升级后的观察窗口结束时间
        self._penalty_at = {}   # key(文件) -> 上次真正降档时间
        self._penalty_debounce = 2.0  # 秒：同一次撞墙风暴只罚一次
        self.stats = {"flood": 0, "down": 0, "up": 0, "lock": 0, "rest": 0}
        # ---- v5 可观测性 ----
        self._flood_n = {}      # key -> 撞墙次数（一次罚站算一次，不是按块数）
        self._storm = {}        # key -> 本轮风暴里撞了几块（仅诊断用）
        self._rest_n = {}       # key -> 休息(1 块仍撞)次数
        self._quiet_sec = {}    # key -> 累计被账号静默的秒数
        # ---- v6-20261230 升降档汇总：页面直接"看得见加了几次、减了几次、最高到几块"
        self._up_n = {}         # key -> 升档次数
        self._down_n = {}       # key -> 降档次数
        self._peak = {}         # key -> 本次任务爬到过的最高块数
        self._move = {}         # key -> 最近一次升降 {ts,t,k,from,to}
        # ---- v6b-20261230 「忽略撞墙」：用户点名要某个任务一直下到完 ----
        self._ignore = set()      # key 集合：这些文件撞了不降档/不静默/不歇长觉
        self._ignore_jobs = set() # jid 集合（落盘，重启仍在）
        # [20261231] 全局「忽略撞墙」：下载页那条控制条上按的，写回配置 DL_IGNORE_FLOOD，
        #   对所有任务/所有文件都生效（不再只是某一个 jid）。手点=永久改规则。
        self._ignore_all = False
        self._job_key = {}        # jid -> 当前 guard_key
        self._ign_n = {}          # key -> 忽略模式下撞墙次数（只为展示）
        self._ign_log = {}        # key -> 上次打日志的时刻（防刷屏）
        self._load_ignore()
        self._lvl_at = {}       # key -> 当前这个"姿态"开始时间（本情况已持续多久）
        self._ev = {}           # key -> deque[{ts,t,k,x}]
        self._cool_log = {}     # key -> (until, 上次打日志时刻)

    # ---------- 配置 ----------
    def configure(self, enabled=None, adapt=None, max_wait=None, up_blocks=None,
                  lock_sec=None, rest_sec=None, max_parts=None, quiet_min=None):
        if enabled is not None:
            self.enabled = bool(enabled)
        if adapt is not None:
            self.adapt = bool(adapt)
        if max_wait is not None:
            self.max_wait = max(1.0, float(max_wait))
        if up_blocks is not None:
            self.up_blocks = max(1, int(up_blocks))
        if lock_sec is not None:
            self.lock_sec = max(1.0, float(lock_sec))
        if rest_sec is not None:
            self.rest_sec = max(0.0, float(rest_sec))
        if max_parts is not None:
            self.max_parts = max(1, int(max_parts))
        if quiet_min is not None:
            self.quiet_min = max(1.0, float(quiet_min))

    # ---------- 事件留痕 ----------
    def _evt(self, key, kind, text):
        """给详情页存一条事件；k = open/up/down/lock/rest/quiet"""
        now = time.time()
        d = self._ev.get(key)
        if d is None:
            d = deque(maxlen=EVENTS_KEEP)
            self._ev[key] = d
        d.append({"ts": now, "t": _hhmmss(now), "k": kind, "x": text})

    # ---------- 账号级静默（撞墙后整个账号停发新请求，到点就放行） ----------
    def set_quiet(self, seconds=None, reason="Flood"):
        """记一次账号级静默：取「服务端秒数、静默下限」的较大值；
        已有更远的截止时间时只延长、不缩短（并发多块同时撞不会被小的盖掉）。"""
        now = time.time()
        try:
            sec = float(seconds) if seconds else self.quiet_min
        except Exception:
            sec = self.quiet_min
        sec = max(self.quiet_min, min(sec, self.max_wait))
        target = now + sec
        if target > self._quiet_until:
            self._quiet_until = target
        # 同一轮风暴 1 秒内只打一条日志
        if now - self._quiet_at >= 1.0:
            self._quiet_at = now
            left = max(0.0, self._quiet_until - now)
            logger.warning(f"⏸ 账号级静默 {left:.0f}s（{reason}）：这段时间所有下载入口都不发新请求")
        return max(0.0, self._quiet_until - now)

    def quiet_left(self):
        left = self._quiet_until - time.time()
        return left if left > 0 else 0.0

    # ---------- 视图 ----------
    def cur_level(self, key):
        cap = max(1, self._cap.get(key, self.max_parts))
        if not self.adapt:
            return cap
        return max(1, min(int(self._level.get(key, cap)), cap))

    def open(self, key, cap, start=None):
        """一次下载开始：登记该文件的分段上限，档位从 start（默认 DL_CHUNK_PARTS）起步。"""
        self._cap[key] = max(1, int(cap))
        if key not in self._level:
            _st = self.max_parts if start is None else max(1, int(start))
            self._level[key] = max(1, min(_st, self._cap[key]))
        self._peak[key] = max(int(self._peak.get(key, 0) or 0), int(self._level[key]))
        self._inflight.setdefault(key, 0)
        self._lvl_at.setdefault(key, time.time())
        # 同一个文件重跑（续传）不重复刷 open 事件
        if not self._ev.get(key) or self._ev[key][-1]["k"] != "open" or \
                time.time() - self._ev[key][-1]["ts"] > 60:
            self._evt(key, "open",
                      f"起步 {self.cur_level(key)} 块（本文件上限 {self._cap[key]} 块）")

    # ---------- 闸门：等冷却 → 抢一个在途名额 ----------
    async def gate(self, key):
        _quiet_logged = False
        while True:
            now = time.time()
            # 1) 账号级静默优先：静默期内谁都不许发新请求（在途的不动，等它自己回来）
            #    [v7f-20261231] 但「忽略撞墙」的文件例外：用户点名要它下完，
            #    不能被同账号别的文件撞出来的静默连坐（它自己仍走下面的短退避）。
            qleft = self.quiet_left()
            if self.enabled and qleft > 0 and key not in self._ignore:
                if qleft > 3 and not _quiet_logged:
                    logger.info(f"⏸ 账号静默剩 {qleft:.0f}s：{key} 暂不发新请求")
                    _quiet_logged = True
                await asyncio.sleep(min(qleft, 5.0) + 0.05)
                continue
            # 2) 这个文件自己的冷却
            until = self._cool.get(key, 0.0)
            if self.enabled and until > now:
                left = until - now
                # [v5] 打真实剩余：以前用 min(left, max_wait)，600s 休息被写成"等 300s"，
                #   用户以为 5 分钟就恢复，实际还要等 10 分钟。分段 5s 睡，不提前发请求。
                _lg = self._cool_log.get(key)
                if (not _lg) or abs(_lg[0] - until) > 0.5 or (now - _lg[1]) >= 60:
                    self._cool_log[key] = (until, now)
                    logger.info(
                        f"⏳ 限流闸：{key} 距解冻还有 {left:.0f}s"
                        f"（分段等，不提前发请求）")
                await asyncio.sleep(min(left, 5.0) + 0.05)
                continue
            # 3) 抢一个在途名额
            if self._inflight.get(key, 0) < self.cur_level(key):
                self._inflight[key] = self._inflight.get(key, 0) + 1
                return
            await asyncio.sleep(0.02)   # 名额满了，等别的分块放回来

    def release(self, key):
        n = self._inflight.get(key, 0) - 1
        self._inflight[key] = n if n > 0 else 0

    # ---------- 结果反馈 ----------
    def ok(self, key):
        """一个 1MB 块成功：够数就往上加一块，加到该文件的段上限为止。"""
        if not self.enabled:
            return
        # 忽略撞墙期间档位冻结：不升也不降，用户要的就是"单块一直下完"
        if key in self._ignore:
            return
        self._good[key] = self._good.get(key, 0) + 1
        if not self.adapt:
            return
        now = time.time()
        # 观察窗口过了就解除锁定，允许重新往上加（否则一撞就被永久压在低档）
        if self._lock_ceiling.get(key) and now > self._watch_until.get(key, 0.0):
            self._lock_ceiling.pop(key, None)
            logger.info(f"🔓 观察窗口已过：{key} 解除档位锁定，允许继续往上加")
        lvl = self.cur_level(key)
        cap = max(1, self._cap.get(key, self.max_parts))
        ceiling = min(cap, self._lock_ceiling.get(key, cap))
        if lvl >= ceiling:
            return
        if self._good[key] < self.up_blocks:
            return
        new = min(ceiling, lvl + 1)
        if new <= lvl:
            return
        self._level[key] = new
        self._good[key] = 0
        self._watch_until[key] = now + self.lock_sec
        self._lvl_at[key] = now
        self.stats["up"] += 1
        self._up_n[key] = self._up_n.get(key, 0) + 1
        self._peak[key] = max(int(self._peak.get(key, 0) or 0), int(new))
        self._move[key] = {"ts": now, "t": _hhmmss(now), "k": "up", "from": int(lvl), "to": int(new)}
        self._evt(key, "up", f"分块 {lvl} → {new}（连续顺畅，观察 {int(self.lock_sec)}s）")
        logger.info(f"🔼 连续顺畅：分块 {lvl} → {new}（观察 {int(self.lock_sec)}s，再撞就锁回 {lvl}）")

    def flood(self, key, seconds=None, premium=False):
        """撞墙：先按服务端秒数给「账号」静默，再把这个文件降一块（1 块还撞才歇）。"""
        now = time.time()
        try:
            raw = float(seconds) if seconds else 15.0
        except Exception:
            raw = 15.0
                # 账号级静默：服务端让等就等满（至少 quiet_min），所有入口一起停发新请求
        _q_before = self.quiet_left()
        # 「忽略撞墙」：用户点名这个任务要下完 —— 撞了不降档、不锁、不给账号静默、不歇 600s，
        #   只短退避（5~20s）接着拉。撞墙次数照记，只为展示，不参与决策。
        if self.enabled and key in self._ignore:
            self._ign_n[key] = self._ign_n.get(key, 0) + 1
            short = min(max(raw, 5.0), 20.0)
            self._cool[key] = max(self._cool.get(key, 0.0), now + short)
            if (now - self._ign_log.get(key, 0.0)) >= 20:
                self._ign_log[key] = now
                logger.info(f"🚫 忽略撞墙：{key} 累计撞 {self._ign_n[key]} 次，"
                            f"不降档/不静默/不歇长觉，{short:.0f}s 后接着拉")
                self._evt(key, "ign",
                          f"忽略撞墙：本次不处理，{short:.0f}s 后继续（累计撞 {self._ign_n[key]} 次）")
            return short
        self.set_quiet(raw, reason="FloodPremiumWait" if premium else "FloodWait")
        _q_add = max(0.0, self.quiet_left() - _q_before)
        if _q_add >= 1.0:
            self._quiet_sec[key] = self._quiet_sec.get(key, 0.0) + _q_add
            self._evt(key, "quiet",
                      f"撞 {'Premium' if premium else '普通'} 限流（服务端要等 {raw:.0f}s）：账号静默 {_q_add:.0f}s")
        wait = max(1.0, min(raw, self.max_wait)) + random.uniform(0.5, 2.0)
        self._cool[key] = max(self._cool.get(key, 0.0), now + wait)
        self.stats["flood"] += 1
        self._storm[key] = self._storm.get(key, 0) + 1

        if not self.enabled:
            return wait

        # 同一轮撞墙风暴只罚一次（多块同时撞会各报一条限流，罚多次会一口气砸到底）
        #   [v5] 撞墙次数也只按"真正罚一次"算，否则 4 块同时撞会被记成 4 次，数字虚高
        if now - self._penalty_at.get(key, 0.0) < self._penalty_debounce:
            return wait
        self._penalty_at[key] = now
        self._flood_n[key] = self._flood_n.get(key, 0) + 1
        self._storm[key] = 0

        lvl = self.cur_level(key)
        if self.adapt and lvl > 1:
            # 每次只降一块（用户口径：1 块 1 块地加减），不一次砍半
            new = max(1, lvl - 1)
            self._level[key] = new
            self._good[key] = 0
            self._lvl_at[key] = now
            self.stats["down"] += 1
            self._down_n[key] = self._down_n.get(key, 0) + 1
            self._move[key] = {"ts": now, "t": _hhmmss(now), "k": "down", "from": int(lvl), "to": int(new)}
            if now < self._watch_until.get(key, 0.0):
                self._lock_ceiling[key] = min(self._lock_ceiling.get(key, new), new)
                self.stats["lock"] += 1
                self._evt(key, "lock", f"刚升到 {lvl} 块就撞墙，锁在 {new} 块不再往上加")
                logger.warning(
                    f"🔒 刚升到 {lvl} 块就当头撞墙：锁在 {new} 块不再往上加（防来回抖）")
            self._evt(key, "down",
                      f"分块 {lvl} → {new}（{'Premium' if premium else '普通'}限流，冷却 {wait:.0f}s）")
            logger.info(
                f"🔻 撞限流{'（Premium）' if premium else ''}：分块 {lvl} → {new}"
                f"（只影响这个文件），冷却 {wait:.0f}s")
            return wait

        # 已经 1 块还在撞 → 这个文件歇一段再继续
        self._cool[key] = max(self._cool.get(key, 0.0), now + self.rest_sec)
        self._good[key] = 0
        self._lvl_at[key] = now
        self._rest_n[key] = self._rest_n.get(key, 0) + 1
        self.stats["rest"] += 1
        self._evt(key, "rest",
                  f"1 块仍撞：这个文件休息 {int(self.rest_sec)}s（醒来从 1 块继续）")
        logger.warning(
            f"😴 1 块仍撞：这个文件休息 {int(self.rest_sec)}s，醒来从 1 块继续")
        return wait

    # ---------- 「忽略撞墙」：这个任务撞了也不管，一直往下拉 ----------
    def _load_ignore(self):
        try:
            with open(IGNORE_PATH, "r", encoding="utf-8") as f:
                d = json.load(f)
            for k, v in (d or {}).items():
                if v:
                    try:
                        self._ignore_jobs.add(int(k))
                    except Exception:
                        pass
        except Exception:
            pass

    def _save_ignore(self):
        try:
            os.makedirs(os.path.dirname(IGNORE_PATH), exist_ok=True)
            with open(IGNORE_PATH, "w", encoding="utf-8") as f:
                json.dump({str(j): True for j in sorted(self._ignore_jobs)}, f)
        except Exception as e:
            logger.warning(f"⚠️ 忽略撞墙标记落盘失败: {e}")

    def set_job_ignore(self, jid, on=True):
        """开关某个任务的「忽略撞墙」。落盘，重启后仍按这个来。"""
        jid = int(jid)
        if on:
            self._ignore_jobs.add(jid)
        else:
            self._ignore_jobs.discard(jid)
        # 这个任务当前正在下的文件跟着变
        key = self._job_key.get(jid)
        if key:
            if on:
                self._ignore.add(key)
                # 已经排上的长休息（600s）立刻取消：用户现在就要它接着拉
                self._cool.pop(key, None)
                self._cool_log.pop(key, None)
            elif not self._ignore_all:
                # 全局没开才真的退回自动阶梯；全局开着时按任务关不掉（规则是全局的）
                self._ignore.discard(key)
        self._save_ignore()
        logger.info(f"🚫 任务 #{jid} {'开启' if on else '关闭'}忽略撞墙"
                    f"（{'撞了不降档/不静默/不歇长觉，一直下' if on else '回到自动阶梯'}）")
        return {"jid": jid, "ignore": bool(on), "jobs": sorted(self._ignore_jobs)}

    def set_global_ignore(self, on=True):
        """[20261231] 全局「忽略撞墙」开关：改的是全局规则，对所有任务/文件都生效。
        落盘由调用方写配置 DL_IGNORE_FLOOD（重启后由 _apply_flood_config 再灌回来）。"""
        self._ignore_all = bool(on)
        if on:
            for k in set(list(self._level) + list(self._cap)):
                self._ignore.add(k)
                self._cool.pop(k, None)
                self._cool_log.pop(k, None)
        else:
            self._ignore.clear()
        logger.info(f"🚫 全局『忽略撞墙』{'开启' if on else '关闭'}"
                    f"（{'以后所有文件撞了都不降档/不静默/不歇长觉' if on else '回到自动阶梯'}）")
        return {"ignore": bool(on)}

    def apply_job_ignore(self, key, jid):
        """引擎每开始一个文件：记住 jid→key，并把这个任务是否忽略撞墙带到这个文件上。"""
        if not key:
            return
        try:
            self._job_key[int(jid)] = key
        except Exception:
            return
        if self._ignore_all or int(jid) in self._ignore_jobs:
            self._ignore.add(key)
        else:
            self._ignore.discard(key)

    def is_ignored(self, key):
        return key in self._ignore

    # ---------- 手动加减分块（人在网页上按的，不算自动升降） ----------
    def manual(self, key, action="up", target=None):
        """手动把某个文件的分块加一/减一（或直接设成 target）。
        只改这个文件允许的在途请求数；已发出去的块不打断，等它们自己回来。
        返回 {parts, parts_max, msg}。"""
        if not key:
            return {"parts": 0, "parts_max": 0, "msg": "读不到这个文件的 key"}
        now = time.time()
        cap = max(1, int(self._cap.get(key, self.max_parts)))
        old = int(self.cur_level(key))
        if target is not None:
            try:
                new = max(1, min(int(target), cap))
            except Exception:
                return {"parts": old, "parts_max": cap, "msg": "要设的块数不是数字"}
        elif action == "up":
            new = min(cap, old + 1)
        elif action == "down":
            new = max(1, old - 1)
        else:
            return {"parts": old, "parts_max": cap, "msg": "动作只支持 up / down / set"}
        if new == old:
            return {"parts": old, "parts_max": cap,
                    "msg": (f"已经是上限 {cap} 块，加不上去了" if new >= cap
                            else "已经是最低 1 块，减不下去了")}
        self._level[key] = new
        self._good[key] = 0                 # 手动动过档，顺畅计数重新数
        self._lvl_at[key] = now
        if new > old:
            # 人往上加：承认这个高度，并清掉"锁死上限"，不让闸立刻又把它压回来
            self._peak[key] = max(int(self._peak.get(key, 0) or 0), int(new))
            if key in self._lock_ceiling:
                self._lock_ceiling.pop(key, None)
        else:
            # 人往下减：把锁也压到新档，防它自己马上又爬回去
            self._lock_ceiling[key] = new
        self._move[key] = {"ts": now, "t": _hhmmss(now), "k": "man", "from": old, "to": new}
        self._evt(key, "man", f"手动：分块 {old} → {new}（人调的）")
        logger.info(f"🖐 手动调分块：{key} {old} → {new}（人按的，不算自动升降）")
        return {"parts": new, "parts_max": cap,
                "msg": f"已手动调成 {new}/{cap} 块（正在跑的那几块会跑完，不会硬砍）"}

    # ---------- v5：给界面看的实时姿态 ----------
    def state(self, key, max_files=1):
        """一个文件的当前下载姿态（详情页直接用，不参与闸逻辑）。"""
        if not key:
            return None
        now = time.time()
        cap = max(1, int(self._cap.get(key, self.max_parts)))
        lvl = self.cur_level(key) if self.adapt else cap
        rest_left = max(0.0, self._cool.get(key, 0.0) - now)
        qleft = self.quiet_left()
        still = max(rest_left, qleft)
        if qleft > 0.5 and qleft >= rest_left:
            posture, posture_text = "quiet", f"账号静默 剩 {int(qleft)}s"
        elif rest_left > 0.5:
            posture, posture_text = "rest", f"休息中 剩 {int(rest_left)}s"
        else:
            posture, posture_text = "down", "下载中"
        evs = list(self._ev.get(key, ()))
        out = [{"t": e["t"], "k": e["k"], "x": e["x"]} for e in evs]
        return {
            "key": key,
            "state": posture,              # down / rest / quiet
            "state_text": posture_text,
            "rest_left": int(rest_left),
            "quiet_left": int(qleft),
            "pieces_wait": int(still),
            "parts": int(lvl),
            "parts_max": int(cap),
            "parts_budget": int(self.max_parts),
            "inflight": int(self._inflight.get(key, 0)),
            "files_max": int(max_files or 1),
            "flood_n": int(self._flood_n.get(key, 0)),
            "up_n": int(self._up_n.get(key, 0)),
            "down_n": int(self._down_n.get(key, 0)),
            "peak": int(self._peak.get(key, 0) or 0),
            "last_move": dict(self._move.get(key) or {}),
            # [v7d-20261231] 当前这个块数是谁定的：man=人在网页上手填的，auto=引擎自动升降/开局档位
            "src": "man" if (self._move.get(key) or {}).get("k") == "man" else "auto",
            "ignore": bool(key in self._ignore),
            "ign_n": int(self._ign_n.get(key, 0)),
            "rest_n": int(self._rest_n.get(key, 0)),
            "quiet_sec": int(self._quiet_sec.get(key, 0)),
            "since": int(max(0.0, now - self._lvl_at.get(key, now))),
            "events": out,
            "events_total": len(self._ev.get(key, ())),
            "locked": int(self._lock_ceiling.get(key, 0) or 0),
            "up_blocks": int(self.up_blocks),
            "rest_sec": int(self.rest_sec),
        }

    # ---------- 维护 ----------
    def reset(self, key=None):
        keys = [key] if key else list(set(list(self._level) + list(self._cap)))
        if not key:
            self.stats = {"flood": 0, "down": 0, "up": 0, "lock": 0, "rest": 0}
        for k in keys:
            for d in (self._level, self._cap, self._good, self._cool, self._inflight,
                      self._lock_ceiling, self._watch_until, self._penalty_at,
                      self._flood_n, self._storm, self._rest_n, self._quiet_sec, self._lvl_at,
                      self._ev, self._cool_log, self._up_n, self._down_n, self._peak, self._move,
                      self._ign_n, self._ign_log):
                d.pop(k, None)

    def snapshot(self):
        now = time.time()
        return {
            "enabled": self.enabled,
            "adapt": self.adapt,
            "level": {k: self.cur_level(k) for k in set(list(self._level) + list(self._cap))},
            "cooling": {k: round(v - now, 1) for k, v in self._cool.items() if v > now},
            "quiet_left": round(self.quiet_left(), 1),
            "locked": dict(self._lock_ceiling),
            "stats": dict(self.stats),
            "flood_per_file": dict(self._flood_n),
        }


# 进程内唯一实例
GUARD = FloodGuard()
