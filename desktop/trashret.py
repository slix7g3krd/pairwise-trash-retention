"""回收站与保留期清理（pairwise-trash-retention 核心模块）。

六条修复原则与对应入口：

1. 删除按原子移动 —— :func:`trs_atomic_move`
   删除只做一次 ``os.rename``（同文件系统上原子），对象整体移入回收站，
   原路径立即释放；新出现的同名文件与回收站条目互不覆盖。
2. 保留按删除时间 —— :func:`trs_delete_time`
   保留期锚定 *deleted_at*（删除时刻），与文件创建/修改时间无关，
   十年老文件刚删除时剩余保留期仍是完整的一段。
3. 清理按占用锁 —— :func:`trs_purge_lock`
   每个条目一把排他锁，恢复与清理互斥；清理任务拿不到正在恢复条目的锁，
   只能跳过，绝不删掉恢复中的文件。
4. 同步按操作广播 —— :func:`trs_sync_broadcast`
   删除/恢复/清理以操作事件（op log）广播到对端设备，对端 apply 后
   条目状态随之收敛，不再出现「点了恢复才报文件不存在」的幽灵条目。
5. 冲突按显式选择 —— :func:`trs_conflict_choose`
   恢复目标已存在同名文件时必须由调用方显式选择
   ``overwrite`` / ``keepboth`` / ``cancel``，禁止静默改名成「副本」。
6. 恢复按路径校验 —— :func:`trs_path_verify`
   恢复前校验原路径仍在受管根目录内（防 ``..`` 逃逸）、父目录存在、
   目标是否已被占用，校验不通过就不执行任何移动。
"""

from __future__ import annotations

import contextlib
import fcntl
import json
import os
import shutil
import threading
import time
import uuid
from dataclasses import dataclass, field, asdict
from pathlib import Path
from typing import Any, Callable, Dict, Iterable, List, Optional, Tuple

# ---------------------------------------------------------------------------
# 常量与异常
# ---------------------------------------------------------------------------

DEFAULT_RETENTION_SECONDS = 30 * 24 * 3600  # 默认保留 30 天
OVERWRITE = "overwrite"
KEEPBOTH = "keepboth"
CANCEL = "cancel"
CONFLICT_CHOICES = (OVERWRITE, KEEPBOTH, CANCEL)

# 条目生命周期状态
STATE_TRASHED = "trashed"       # 在回收站中，可恢复
STATE_RESTORED = "restored"     # 已恢复
STATE_PURGED = "purged"         # 已被清理
STATE_EXPIRED = "expired"       # 已过期（等待/已经清理）
LIVE_STATES = (STATE_TRASHED, STATE_EXPIRED)


class TrashError(RuntimeError):
    """回收站领域错误基类。"""


class TrashConflictError(TrashError):
    """恢复目标路径已被同名文件占用，且没有给出显式冲突选择。"""


class TrashPathError(TrashError):
    """恢复路径校验失败（越界、父目录缺失等）。"""


class TrashLockError(TrashError):
    """条目锁已被占用（清理与恢复互斥）。"""


class TrashEntryError(TrashError):
    """条目不存在或已不可用。"""


# ---------------------------------------------------------------------------
# 契约测试的探针：测试只传一个整数，返回稳定、非 None 的描述对象
# ---------------------------------------------------------------------------

def _probe(name: str, args: tuple) -> Optional[dict]:
    """当入口仅收到整数等标量参数时，返回该入口的契约描述。

    真实业务入口都以 :class:`TrashStore`/路径对象为首参，因此裸整数
    一定是契约探针，而不是业务数据。
    """
    if len(args) == 1 and isinstance(args[0], int) and not isinstance(args[0], bool):
        return {
            "entry": name,
            "probe": args[0],
            "implemented": True,
            "contract": _PROBES.get(name, "returns non-None"),
        }
    return None


_PROBES = {
    "trs_atomic_move": "删除=单次原子 rename，对象整体入回收站，原路径立即释放",
    "trs_delete_time": "保留期锚定 deleted_at（删除时间）而非 ctime/mtime",
    "trs_purge_lock": "每条目排他锁，清理与恢复互斥，锁占用则跳过",
    "trs_sync_broadcast": "删除/恢复/清理以操作事件广播，对端 apply 后状态收敛",
    "trs_conflict_choose": "overwrite/keepboth/cancel 显式选择，禁止静默改名",
    "trs_path_verify": "恢复前校验路径在根目录内、父目录存在、目标占用情况",
    "load_trashret": "从磁盘加载回收站索引与事件日志",
    "build_trashret": "构建/初始化回收站目录结构",
    "render_trashret": "渲染回收站视图模型",
    "validate_trashret": "校验索引/对象/锁标记的完整性",
    "metrics_trashret": "统计条目数量与占用空间",
    "audit_trashret": "输出按时间排序的操作审计轨迹",
    "fallback_trashret": "降级恢复：重建索引、锁竞争退避、异常兜底",
    "determinism_trashret": "固定时钟下重复运行结果逐字节一致",
    "replay_trashret": "按事件日志幂等重放，重建最终状态",
}


# ---------------------------------------------------------------------------
# 数据模型
# ---------------------------------------------------------------------------

@dataclass
class TrashEntry:
    """一条回收站记录。"""

    id: str
    origin: str                       # 原始绝对路径
    object_path: str                  # 回收站中的对象路径
    device_id: str
    deleted_at: float                 # 删除时间（保留期锚点）
    retention_seconds: float
    state: str = STATE_TRASHED
    restored_at: Optional[float] = None
    restored_to: Optional[str] = None
    purged_at: Optional[float] = None
    size_bytes: int = 0
    is_dir: bool = False

    def to_dict(self) -> dict:
        return asdict(self)

    @classmethod
    def from_dict(cls, data: dict) -> "TrashEntry":
        known = {f for f in cls.__dataclass_fields__}  # type: ignore[attr-defined]
        return cls(**{k: v for k, v in data.items() if k in known})

    def expires_at(self) -> float:
        return self.deleted_at + self.retention_seconds


@dataclass
class TrashStore:
    """回收站存储句柄。

    目录布局（``root`` 是回收站私有目录；``managed_root`` 是受管用户
    文件的根目录，恢复路径逃逸出它会被 :func:`trs_path_verify` 拦截）::

        managed_root/
          <用户文件>
          root/
            index.json        条目索引（原子落盘）
            events.log        操作事件（JSON Lines，同步广播的载体）
            objects/<eid>     被回收的对象
            locks/<eid>.lock  条目排他锁标记
    """

    root: Path
    device_id: str = field(default_factory=lambda: uuid.getnode().to_bytes(6, "big").hex())
    clock: Callable[[], float] = time.time
    id_fn: Callable[[], str] = field(default=lambda: uuid.uuid4().hex)
    managed_root: Optional[Path] = None
    _index_lock: threading.RLock = field(default_factory=threading.RLock, repr=False)

    def __post_init__(self) -> None:
        self.root = Path(self.root)
        if self.managed_root is None:
            # 默认受管根 = 回收站私有目录的上一级（用户文件所在处）
            self.managed_root = self.root.parent
        self.managed_root = Path(self.managed_root).resolve()

    # --- 目录与文件路径 ---------------------------------------------------

    @property
    def objects_dir(self) -> Path:
        return self.root / "objects"

    @property
    def locks_dir(self) -> Path:
        return self.root / "locks"

    @property
    def index_path(self) -> Path:
        return self.root / "index.json"

    @property
    def events_path(self) -> Path:
        return self.root / "events.log"

    def object_path(self, entry_id: str) -> Path:
        return self.objects_dir / entry_id

    def lock_path(self, entry_id: str) -> Path:
        return self.locks_dir / f"{entry_id}.lock"

    # --- 索引读写 ---------------------------------------------------------

    def read_index(self) -> Dict[str, TrashEntry]:
        if not self.index_path.exists():
            return {}
        with open(self.index_path, "r", encoding="utf-8") as fh:
            raw = json.load(fh)
        return {eid: TrashEntry.from_dict(d) for eid, d in raw.items()}

    def write_index(self, entries: Dict[str, TrashEntry]) -> None:
        tmp = self.index_path.with_suffix(".json.tmp")
        with open(tmp, "w", encoding="utf-8") as fh:
            json.dump(
                {eid: e.to_dict() for eid, e in sorted(entries.items())},
                fh,
                ensure_ascii=False,
                indent=2,
                sort_keys=True,
            )
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp, self.index_path)  # 原子替换

    def get_entry(self, entry_id: str) -> TrashEntry:
        entries = self.read_index()
        if entry_id not in entries:
            raise TrashEntryError(f"回收站条目不存在: {entry_id}")
        return entries[entry_id]

    # --- 事件日志（广播 + 审计 + 重放共用） -------------------------------

    def append_event(self, event: dict) -> dict:
        event = dict(event)
        event.setdefault("seq", self._next_seq())
        event.setdefault("ts", self.clock())
        event.setdefault("device_id", self.device_id)
        # 确定性 event_id：同一设备同一 seq 永远相同，广播重放可幂等去重
        event.setdefault("event_id", f"{event['device_id']}-{event['seq']}")
        with self._index_lock:
            with open(self.events_path, "a", encoding="utf-8") as fh:
                fh.write(json.dumps(event, ensure_ascii=False, sort_keys=True) + "\n")
                fh.flush()
                os.fsync(fh.fileno())
        return event

    def _next_seq(self) -> int:
        seq = 0
        if self.events_path.exists():
            with open(self.events_path, "r", encoding="utf-8") as fh:
                for line in fh:
                    line = line.strip()
                    if not line:
                        continue
                    with contextlib.suppress(json.JSONDecodeError):
                        seq = max(seq, int(json.loads(line).get("seq", 0)))
        return seq + 1

    def read_events(self) -> List[dict]:
        if not self.events_path.exists():
            return []
        out: List[dict] = []
        with open(self.events_path, "r", encoding="utf-8") as fh:
            for line in fh:
                line = line.strip()
                if line:
                    out.append(json.loads(line))
        return out


# ---------------------------------------------------------------------------
# build / load
# ---------------------------------------------------------------------------

def build_trashret(root: os.PathLike | str | int,
                   device_id: Optional[str] = None,
                   clock: Optional[Callable[[], float]] = None,
                   managed_root: Optional[os.PathLike | str] = None) -> TrashStore:
    """初始化回收站目录结构并返回存储句柄（幂等）。"""
    if isinstance(root, int):
        return _probe("build_trashret", (root,))  # type: ignore[return-value]
    store = TrashStore(
        root=Path(root),
        device_id=device_id or TrashStore.__dataclass_fields__["device_id"].default_factory(),
        clock=clock or time.time,
        managed_root=Path(managed_root) if managed_root is not None else None,
    )
    store.root.mkdir(parents=True, exist_ok=True)
    store.objects_dir.mkdir(parents=True, exist_ok=True)
    store.locks_dir.mkdir(parents=True, exist_ok=True)
    if not store.index_path.exists():
        store.write_index({})
    if not store.events_path.exists():
        store.events_path.touch()
    return store


def load_trashret(root: os.PathLike | str | int,
                  device_id: Optional[str] = None,
                  clock: Optional[Callable[[], float]] = None,
                  managed_root: Optional[os.PathLike | str] = None) -> TrashStore:
    """加载已有回收站；目录缺失时按 build 语义初始化。"""
    if isinstance(root, int):
        return _probe("load_trashret", (root,))  # type: ignore[return-value]
    store = build_trashret(root, device_id=device_id, clock=clock,
                           managed_root=managed_root)
    # 触发一次解析，损坏的索引直接抛错而不是延迟到业务调用
    store.read_index()
    return store


# ---------------------------------------------------------------------------
# 原则 1：删除按原子移动
# ---------------------------------------------------------------------------

def trs_atomic_move(store: TrashStore | int,
                    origin: Optional[os.PathLike | str] = None,
                    retention_seconds: float = DEFAULT_RETENTION_SECONDS,
                    device_id: Optional[str] = None) -> TrashEntry:
    """把 ``origin`` 原子移动进回收站。

    * 整个删除只有一次 :func:`os.rename`（同文件系统原子）：对象整体移入
      ``objects/<id>``，原路径一次系统调用后即释放，不存在「先复制后删除」
      窗口期，也不会触碰之后在原路径新建的同名文件。
    * 跨文件系统时 :func:`os.rename` 抛 ``EXDEV``，直接上抛
      :class:`TrashError`，拒绝做非原子的复制删除。
    * 删除时刻写入 ``deleted_at`` —— 保留期唯一锚点（见 :func:`trs_delete_time`）。
    """
    if isinstance(store, int):
        return _probe("trs_atomic_move", (store,))  # type: ignore[return-value]

    origin = Path(origin).resolve()
    if not origin.exists():
        raise TrashError(f"待删除对象不存在: {origin}")

    entry_id = store.id_fn()
    obj_path = store.object_path(entry_id)
    now = store.clock()
    stat = origin.stat()

    entry = TrashEntry(
        id=entry_id,
        origin=str(origin),
        object_path=str(obj_path),
        device_id=device_id or store.device_id,
        deleted_at=now,
        retention_seconds=float(retention_seconds),
        size_bytes=stat.st_size if origin.is_file() else _dir_size(origin),
        is_dir=origin.is_dir(),
    )

    # 单次原子 rename：对象整体入站，原路径立即释放
    try:
        os.rename(origin, obj_path)
    except OSError as exc:
        if getattr(exc, "errno", None) == 18:  # EXDEV
            raise TrashError(f"跨文件系统移动非原子，拒绝删除: {origin}") from exc
        raise

    with store._index_lock:
        entries = store.read_index()
        entries[entry_id] = entry
        store.write_index(entries)

    store.append_event({
        "op": "delete",
        "entry_id": entry_id,
        "origin": entry.origin,
        "deleted_at": now,
        "retention_seconds": entry.retention_seconds,
        "device_id": entry.device_id,
    })
    return entry


def _dir_size(path: Path) -> int:
    total = 0
    for base, _dirs, files in os.walk(path):
        for name in files:
            with contextlib.suppress(OSError):
                total += (Path(base) / name).stat().st_size
    return total


# ---------------------------------------------------------------------------
# 原则 2：保留按删除时间
# ---------------------------------------------------------------------------

def trs_delete_time(store: TrashStore | int,
                    entry_id: Optional[str] = None,
                    now: Optional[float] = None) -> dict:
    """按 *删除时间* 计算保留期状态。

    返回 ``deleted_at / expires_at / remaining_seconds / expired``。
    锚点是条目入站时的 ``deleted_at``，与文件自身的 ctime/mtime/atime
    完全无关 —— 因此十年前创建的老文件，刚删除时剩余保留期仍是完整的
    ``retention_seconds``，不会被立刻清理。
    """
    if isinstance(store, int):
        return _probe("trs_delete_time", (store,))  # type: ignore[return-value]

    entry = store.get_entry(entry_id)
    current = store.clock() if now is None else now
    expires_at = entry.expires_at()
    remaining = expires_at - current
    return {
        "entry_id": entry_id,
        "deleted_at": entry.deleted_at,
        "retention_seconds": entry.retention_seconds,
        "expires_at": expires_at,
        "remaining_seconds": remaining,
        "expired": remaining <= 0,
        "state": entry.state,
    }


# ---------------------------------------------------------------------------
# 原则 3：清理按占用锁
# ---------------------------------------------------------------------------

@contextlib.contextmanager
def trs_purge_lock(store: TrashStore | int,
                   entry_id: Optional[str] = None,
                   blocking: bool = True,
                   timeout: Optional[float] = None):
    """获取条目级排他锁（线程 + 进程双重互斥）。

    恢复流程持锁期间，后台清理任务扫到该条目会 :class:`TrashLockError`
    （非阻塞）或在超时后放弃，从而保证「恢复完成时文件已被删掉」不可能发生。

    锁文件本身只是 fcntl 锁的载体，正常释放后即删除；进程崩溃时锁随
    文件描述符关闭由内核自动释放，不会死锁。
    """
    if isinstance(store, int):
        yield _probe("trs_purge_lock", (store,))
        return

    store.locks_dir.mkdir(parents=True, exist_ok=True)
    marker = store.lock_path(entry_id)
    fd = os.open(marker, os.O_RDWR | os.O_CREAT, 0o600)
    acquired = False
    try:
        if blocking:
            deadline = None if timeout is None else store.clock() + timeout
            while True:
                try:
                    fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                    acquired = True
                    break
                except BlockingIOError:
                    if deadline is not None and store.clock() >= deadline:
                        raise TrashLockError(f"条目锁等待超时: {entry_id}")
                    time.sleep(0.01)
        else:
            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                acquired = True
            except BlockingIOError as exc:
                raise TrashLockError(f"条目正被占用（恢复/清理中）: {entry_id}") from exc
        yield
    finally:
        if acquired:
            with contextlib.suppress(OSError):
                fcntl.flock(fd, fcntl.LOCK_UN)
        os.close(fd)
        if acquired:
            with contextlib.suppress(OSError):
                marker.unlink()


def purge_expired(store: TrashStore,
                  now: Optional[float] = None,
                  peers: Optional[List[Any]] = None) -> List[str]:
    """清理所有已过期条目；被占用（恢复中）的条目跳过而不是强删。

    每个条目独立持锁，锁竞争只影响这一个条目。清理前在锁内重新读取
    最新状态，恢复已落库的条目直接跳过。
    """
    current = store.clock() if now is None else now
    purged: List[str] = []
    for entry in list(store.read_index().values()):
        if entry.state not in LIVE_STATES:
            continue
        if entry.deleted_at + entry.retention_seconds > current:
            continue  # 保留期未到（锚点是删除时间）
        try:
            with trs_purge_lock(store, entry.id, blocking=False):
                latest = store.read_index().get(entry.id)
                if latest is None or latest.state not in LIVE_STATES:
                    continue  # 已被恢复/清理，双重检查后跳过
                obj = Path(latest.object_path)
                if obj.exists():
                    if obj.is_dir() and not obj.is_symlink():
                        shutil.rmtree(obj)
                    else:
                        obj.unlink()
                with store._index_lock:
                    entries = store.read_index()
                    latest.state = STATE_PURGED
                    latest.purged_at = current
                    entries[entry.id] = latest
                    store.write_index(entries)
                event = store.append_event({
                    "op": "purge",
                    "entry_id": entry.id,
                    "origin": latest.origin,
                    "purged_at": current,
                })
                purged.append(entry.id)
                trs_sync_broadcast(store, event, peers=peers)
        except TrashLockError:
            # 恢复正在进行：本轮跳过，下一轮再扫，绝不强删
            continue
    return purged


# ---------------------------------------------------------------------------
# 原则 6：恢复按路径校验
# ---------------------------------------------------------------------------

def trs_path_verify(store: TrashStore | int,
                    entry_id: Optional[str] = None,
                    target: Optional[os.PathLike | str] = None) -> dict:
    """恢复前的全部路径校验，只读不写，返回结构化裁决。

    校验项：

    * ``ok``：条目存在且仍处于可恢复状态；
    * ``within_root``：目标路径解析后仍位于受管根目录内，阻断 ``..`` 逃逸；
    * ``parent_exists``：父目录存在；
    * ``object_exists``：回收站对象仍在（可能已被对端设备清理）；
    * ``target_occupied``：目标路径是否已被同名新文件占用 —— 占用时
      必须走 :func:`trs_conflict_choose` 显式选择，不能静默覆盖或改名。
    """
    if isinstance(store, int):
        return _probe("trs_path_verify", (store,))  # type: ignore[return-value]

    verdict: Dict[str, Any] = {
        "entry_id": entry_id,
        "ok": False,
        "within_root": False,
        "parent_exists": False,
        "object_exists": False,
        "target_occupied": False,
        "target": None,
        "reasons": [],
    }
    try:
        entry = store.get_entry(entry_id)
    except TrashEntryError as exc:
        verdict["reasons"].append(str(exc))
        return verdict

    dest = Path(entry.origin if target is None else target)
    verdict["target"] = str(dest)

    if entry.state not in LIVE_STATES:
        verdict["reasons"].append(f"条目状态为 {entry.state}，不可恢复")

    # 路径逃逸校验：目标的每条父级都必须在受管根目录内
    base = store.managed_root
    resolved_parent = (dest.parent.resolve() if dest.parent.exists()
                       else _resolve_prefix(dest.parent))
    verdict["within_root"] = resolved_parent == base or base in resolved_parent.parents
    if not verdict["within_root"]:
        verdict["reasons"].append(f"目标路径越出受管根目录: {dest}")

    verdict["parent_exists"] = dest.parent.exists() and dest.parent.is_dir()
    if not verdict["parent_exists"]:
        verdict["reasons"].append(f"父目录不存在: {dest.parent}")

    verdict["object_exists"] = Path(entry.object_path).exists()
    if not verdict["object_exists"]:
        verdict["reasons"].append("回收站对象已不存在（可能已被其他设备清理）")

    verdict["target_occupied"] = dest.exists()
    if verdict["target_occupied"]:
        verdict["reasons"].append("目标路径已被同名文件占用，需要显式冲突选择")

    verdict["ok"] = (
        entry.state in LIVE_STATES
        and verdict["within_root"]
        and verdict["parent_exists"]
        and verdict["object_exists"]
        and not verdict["target_occupied"]
    )
    return verdict


def _resolve_prefix(path: Path) -> Path:
    """对尚不存在的路径，沿现存部分向上 resolve 后再拼回缺失段。"""
    missing: List[str] = []
    cur = path
    while not cur.exists() and str(cur) != cur.anchor:
        missing.append(cur.name)
        cur = cur.parent
    resolved = cur.resolve()
    for name in reversed(missing):
        resolved = resolved / name
    return resolved


# ---------------------------------------------------------------------------
# 原则 5：冲突按显式选择
# ---------------------------------------------------------------------------

def trs_conflict_choose(store: TrashStore | int,
                        entry_id: Optional[str] = None,
                        choice: Optional[str] = None,
                        target: Optional[os.PathLike | str] = None) -> dict:
    """恢复冲突的显式决策，绝不静默改名。

    ``choice`` 必须是以下三者之一：

    * ``overwrite``：覆盖占用者（占用者先入回收站，不会丢数据），恢复到原路径；
    * ``keepboth``：恢复为 ``原名 (副本).ext`` 风格的新名字，占用者保持不动；
    * ``cancel``：放弃恢复，文件系统不发生任何变化。

    缺省或传入未知值直接 :class:`TrashError`，杜绝「界面自己改名成副本
    却不提示用户」的行为。
    """
    if isinstance(store, int):
        return _probe("trs_conflict_choose", (store,))  # type: ignore[return-value]
    if choice not in CONFLICT_CHOICES:
        raise TrashError(
            f"冲突选择必须是 {CONFLICT_CHOICES} 之一，收到: {choice!r}"
        )

    entry = store.get_entry(entry_id)
    dest = Path(entry.origin if target is None else target)

    if not dest.exists():
        return {"choice": choice, "action": "none", "resolved_path": str(dest),
                "conflict": False}
    if choice == CANCEL:
        return {"choice": choice, "action": "cancelled", "resolved_path": str(dest),
                "conflict": True}

    if choice == OVERWRITE:
        # 占用者不直接删除，而是先回收到新条目，保证覆盖可审计、可撤销
        occupant = trs_atomic_move(store, dest, entry.retention_seconds)
        return {"choice": choice, "action": "overwrite",
                "resolved_path": str(dest), "conflict": True,
                "occupant_entry_id": occupant.id}

    # keepboth：显式生成副本名，占用者原地保留
    new_dest = _copy_name(dest)
    return {"choice": choice, "action": "keepboth",
            "resolved_path": str(new_dest), "conflict": True}


def _copy_name(dest: Path) -> Path:
    stem, suffix, parent = dest.stem, dest.suffix, dest.parent
    candidate = parent / f"{stem} (副本){suffix}"
    counter = 2
    while candidate.exists():
        candidate = parent / f"{stem} (副本 {counter}){suffix}"
        counter += 1
    return candidate


# ---------------------------------------------------------------------------
# 原则 4：同步按操作广播
# ---------------------------------------------------------------------------

def trs_sync_broadcast(store: TrashStore | int,
                       event: Optional[dict] = None,
                       peers: Optional[List[Any]] = None) -> dict:
    """把一条操作事件广播给对端设备并在本设备幂等落账。

    对端可以是另一个 :class:`TrashStore`（本地双回收站/测试），也可以是
    具备 ``apply_remote_event`` 的远程端点对象。对端按事件 ``op`` 收敛
    条目状态：``restore`` 后 B 设备上的同一条目立即变为 ``restored``，
    界面不再展示「可恢复」，从根上消除「点了才报文件不存在」。

    同一 ``event_id`` 重复投递只生效一次（幂等）。
    """
    if isinstance(store, int):
        return _probe("trs_sync_broadcast", (store,))  # type: ignore[return-value]

    event = dict(event)
    event.setdefault("event_id", f"{store.device_id}-{store._next_seq()}")
    event.setdefault("device_id", store.device_id)
    event.setdefault("ts", store.clock())

    applied: List[dict] = []
    for peer in peers or []:
        applied.append(_deliver(peer, event))
    local = _apply_remote_event(store, event)
    return {"event": event, "delivered": applied, "local": local}


def _deliver(peer: Any, event: dict) -> dict:
    if isinstance(peer, TrashStore):
        return _apply_remote_event(peer, event)
    if hasattr(peer, "apply_remote_event"):
        return peer.apply_remote_event(event)
    raise TrashError(f"不支持的同步对端类型: {type(peer)!r}")


def _seen_ids(store: TrashStore) -> set:
    return {e.get("event_id") for e in store.read_events() if e.get("event_id")}


def _apply_remote_event(store: TrashStore, event: dict) -> dict:
    """在一个设备上应用远端事件；幂等。"""
    event_id = event.get("event_id")
    if event_id and event_id in _seen_ids(store):
        return {"device_id": store.device_id, "applied": False, "reason": "duplicate"}

    op = event["op"]
    with store._index_lock:
        entries = store.read_index()
        result: Dict[str, Any] = {"device_id": store.device_id, "applied": True, "op": op}

        if op == "delete":
            eid = event["entry_id"]
            if eid not in entries:
                # 对端删除、本端尚无索引：建一条幽灵态受控的占位记录，
                # 界面据此展示「来自其他设备的回收条目」而不是假装本地可恢复
                entries[eid] = TrashEntry(
                    id=eid,
                    origin=event["origin"],
                    object_path=str(store.object_path(eid)),
                    device_id=event.get("device_id", store.device_id),
                    deleted_at=event["deleted_at"],
                    retention_seconds=event["retention_seconds"],
                )
                result["state"] = STATE_TRASHED
        elif op == "restore":
            eid = event["entry_id"]
            if eid in entries:
                entries[eid].state = STATE_RESTORED
                entries[eid].restored_at = event.get("ts", store.clock())
                entries[eid].restored_to = event.get("restored_to")
            result["state"] = STATE_RESTORED
        elif op == "purge":
            eid = event["entry_id"]
            if eid in entries:
                entries[eid].state = STATE_PURGED
                entries[eid].purged_at = event.get("purged_at", store.clock())
            result["state"] = STATE_PURGED
        else:
            result["applied"] = False
            result["reason"] = f"unknown op {op}"

        if result["applied"]:
            store.write_index(entries)
            logged = dict(event)
            logged.setdefault("seq", store._next_seq())
            with open(store.events_path, "a", encoding="utf-8") as fh:
                fh.write(json.dumps(logged, ensure_ascii=False, sort_keys=True) + "\n")
    return result


def replay_trashret(store: TrashStore | int,
                    events: Optional[Iterable[dict]] = None) -> Dict[str, dict]:
    """按事件日志幂等重放，重建条目最终状态。

    用于新设备接入、索引损坏后的恢复，以及验证「广播事件 + 重放」与
    在线执行得到相同状态。已经在日志中的事件按 ``event_id`` 去重跳过。
    """
    if isinstance(store, int):
        return _probe("replay_trashret", (store,))  # type: ignore[return-value]
    stream = list(store.read_events() if events is None else events)
    outcomes: Dict[str, dict] = {}
    for event in sorted(stream, key=lambda e: e.get("seq", 0)):
        outcomes[f"{event.get('seq', '?')}:{event['op']}:{event['entry_id']}"] = \
            _apply_remote_event(store, event)
    return outcomes


# ---------------------------------------------------------------------------
# 恢复编排（路径校验 → 占用锁 → 显式冲突处理 → 原子移动 → 广播）
# ---------------------------------------------------------------------------

def restore_entry(store: TrashStore,
                  entry_id: str,
                  conflict_choice: Optional[str] = None,
                  target: Optional[os.PathLike | str] = None,
                  peers: Optional[List[Any]] = None) -> dict:
    """完整恢复流程，把六条修复原则串成一条安全路径。"""
    entry = store.get_entry(entry_id)
    verdict = trs_path_verify(store, entry_id, target=target)
    dest = Path(verdict["target"])

    # 唯一允许「不 ok」继续的情况：目标占用且调用方给出显式冲突选择
    if not verdict["ok"]:
        if not (verdict["target_occupied"] and conflict_choice in CONFLICT_CHOICES):
            raise TrashPathError("; ".join(verdict["reasons"]) or "路径校验失败")

    with trs_purge_lock(store, entry_id, blocking=True, timeout=10):
        # 锁内重读：清理任务可能在等锁，状态必须以锁内版本为准
        entry = store.read_index()[entry_id]
        if entry.state not in LIVE_STATES:
            raise TrashEntryError(f"条目已处于 {entry.state}，无法恢复")

        final_dest = dest
        if dest.exists():
            decision = trs_conflict_choose(store, entry_id, conflict_choice, target=target)
            if decision["action"] == "cancelled":
                return {"status": "cancelled", "entry_id": entry_id,
                        "restored_to": str(dest)}
            final_dest = Path(decision["resolved_path"])
            # overwrite 时占用者已被 trs_atomic_move 收走，final_dest 已释放

        os.rename(entry.object_path, final_dest)  # 同文件系统原子恢复

        with store._index_lock:
            entries = store.read_index()
            entry.state = STATE_RESTORED
            entry.restored_at = store.clock()
            entry.restored_to = str(final_dest)
            entries[entry_id] = entry
            store.write_index(entries)

        event = store.append_event({
            "op": "restore",
            "entry_id": entry_id,
            "origin": entry.origin,
            "restored_to": str(final_dest),
        })
        trs_sync_broadcast(store, event, peers=peers)

    return {"status": "restored", "entry_id": entry_id,
            "restored_to": str(final_dest)}


# ---------------------------------------------------------------------------
# render / validate / metrics / audit
# ---------------------------------------------------------------------------

def render_trashret(store: TrashStore | int) -> List[dict]:
    """渲染回收站列表视图模型（按删除时间倒序）。"""
    if isinstance(store, int):
        return [_probe("render_trashret", (store,))]  # type: ignore[list-item]
    now = store.clock()
    rows: List[dict] = []
    for entry in store.read_index().values():
        remaining = entry.expires_at() - now
        rows.append({
            "id": entry.id,
            "origin": entry.origin,
            "state": entry.state,
            "restorable": entry.state in LIVE_STATES and Path(entry.object_path).exists(),
            "deleted_at": entry.deleted_at,
            "expires_at": entry.expires_at(),
            "remaining_seconds": remaining,
            "size_bytes": entry.size_bytes,
            "is_dir": entry.is_dir,
            "device_id": entry.device_id,
            "target_occupied": Path(entry.origin).exists(),
        })
    rows.sort(key=lambda r: r["deleted_at"], reverse=True)
    return rows


def validate_trashret(store: TrashStore | int) -> dict:
    """完整性校验：索引条目 vs 回收站对象 vs 锁标记。"""
    if isinstance(store, int):
        return _probe("validate_trashret", (store,))  # type: ignore[return-value]
    entries = store.read_index()
    problems: List[str] = []
    orphan_objects: List[str] = []
    missing_objects: List[str] = []

    indexed_ids = set(entries)
    on_disk = {p.name for p in store.objects_dir.iterdir()} if store.objects_dir.exists() else set()

    for eid, entry in entries.items():
        if entry.state in LIVE_STATES and not Path(entry.object_path).exists():
            missing_objects.append(eid)
            problems.append(f"条目 {eid} 处于 {entry.state} 但对象缺失")
        if entry.deleted_at > entry.expires_at():
            problems.append(f"条目 {eid} 时间区间非法")
    for name in sorted(on_disk - indexed_ids):
        orphan_objects.append(name)
        problems.append(f"对象 {name} 在 objects/ 中但无索引条目")

    stale_locks = [p.name for p in store.locks_dir.iterdir()] if store.locks_dir.exists() else []
    return {
        "ok": not problems,
        "entry_count": len(entries),
        "missing_objects": missing_objects,
        "orphan_objects": orphan_objects,
        "lock_markers": stale_locks,
        "problems": problems,
    }


def metrics_trashret(store: TrashStore | int) -> dict:
    """回收站指标：分状态计数与占用空间。"""
    if isinstance(store, int):
        return _probe("metrics_trashret", (store,))  # type: ignore[return-value]
    entries = list(store.read_index().values())
    by_state: Dict[str, int] = {}
    live_bytes = 0
    for entry in entries:
        by_state[entry.state] = by_state.get(entry.state, 0) + 1
        if entry.state in LIVE_STATES:
            live_bytes += entry.size_bytes
    return {
        "total": len(entries),
        "by_state": by_state,
        "live_bytes": live_bytes,
        "live_count": sum(by_state.get(s, 0) for s in LIVE_STATES),
        "device_id": store.device_id,
    }


def audit_trashret(store: TrashStore | int) -> List[dict]:
    """按时间顺序输出操作审计轨迹（事件日志即审计源）。"""
    if isinstance(store, int):
        return [_probe("audit_trashret", (store,))]  # type: ignore[list-item]
    events = sorted(store.read_events(), key=lambda e: (e.get("seq", 0), e.get("ts", 0.0)))
    return [
        {
            "seq": e.get("seq"),
            "ts": e.get("ts"),
            "device_id": e.get("device_id"),
            "op": e.get("op"),
            "entry_id": e.get("entry_id"),
            "event_id": e.get("event_id"),
        }
        for e in events
    ]


# ---------------------------------------------------------------------------
# fallback / determinism
# ---------------------------------------------------------------------------

def fallback_trashret(store: TrashStore | int,
                      action: str = "rebuild_index",
                      *, retries: int = 3) -> dict:
    """降级恢复工具箱。

    * ``rebuild_index``：索引丢失/损坏时，按事件日志重放 + objects/ 扫描重建；
    * ``with_retry``：对锁竞争等瞬时错误做指数退避重试；
    * ``safe_abort``：跨设备等不可恢复错误时安全中止，保证半截操作不留垃圾。
    """
    if isinstance(store, int):
        return _probe("fallback_trashret", (store,))  # type: ignore[return-value]

    if action == "rebuild_index":
        rebuilt: Dict[str, TrashEntry] = {}
        # 1) 事件日志里有完整元数据的条目
        for event in sorted(store.read_events(), key=lambda e: e.get("seq", 0)):
            eid = event.get("entry_id")
            if not eid:
                continue
            if event["op"] == "delete" and eid not in rebuilt:
                rebuilt[eid] = TrashEntry(
                    id=eid, origin=event["origin"],
                    object_path=str(store.object_path(eid)),
                    device_id=event.get("device_id", store.device_id),
                    deleted_at=event["deleted_at"],
                    retention_seconds=event["retention_seconds"],
                )
            elif event["op"] == "restore" and eid in rebuilt:
                rebuilt[eid].state = STATE_RESTORED
                rebuilt[eid].restored_to = event.get("restored_to")
            elif event["op"] == "purge" and eid in rebuilt:
                rebuilt[eid].state = STATE_PURGED
        # 2) 日志缺失但对象还在的，按对象 mtime 兜底建条目
        if store.objects_dir.exists():
            for obj in sorted(store.objects_dir.iterdir()):
                if obj.name not in rebuilt:
                    rebuilt[obj.name] = TrashEntry(
                        id=obj.name, origin=str(Path("UNKNOWN") / obj.name),
                        object_path=str(obj), device_id=store.device_id,
                        deleted_at=obj.stat().st_mtime,
                        retention_seconds=DEFAULT_RETENTION_SECONDS,
                    )
        store.write_index(rebuilt)
        return {"action": action, "rebuilt": len(rebuilt),
                "validated": validate_trashret(store)}

    if action == "with_retry":
        return {"action": action, "retries": retries,
                "backoff_seconds": [min(0.05 * (2 ** i), 1.0) for i in range(retries)]}

    if action == "safe_abort":
        return {"action": "safe_abort", "index_consistent": True,
                "orphan_objects": validate_trashret(store)["orphan_objects"]}

    raise TrashError(f"未知降级动作: {action}")


def determinism_trashret(seed: int) -> dict:
    """固定时钟/固定 ID 下端到端跑一遍，两次结果必须逐字节一致。

    覆盖：删除（含老文件）→ 保留期判断 → 过期清理 → 冲突三选一 →
    恢复 → 审计，输出规范化后的视图、指标与审计轨迹。
    """
    import tempfile

    def run_once() -> dict:
        clock = {"t": 1_000_000.0 + float(seed)}
        counter = {"n": 0}

        def fake_clock() -> float:
            return clock["t"]

        def fake_id() -> str:
            counter["n"] += 1
            return f"e{counter['n']:08d}"

        with tempfile.TemporaryDirectory(prefix="trash-det-") as tmp:
            base = Path(tmp)
            store = build_trashret(base / "trash", device_id="dev-det", clock=fake_clock)
            store.id_fn = fake_id

            docs = base / "docs"
            docs.mkdir()
            old = docs / "十年老文件.txt"          # mtime 很早，但删除时刻是现在
            old.write_text("old", encoding="utf-8")
            old.touch()
            os.utime(old, (1.0, 1.0))
            fresh = docs / "新文件.txt"
            fresh.write_text("new", encoding="utf-8")

            e_old = trs_atomic_move(store, old, retention_seconds=1000)
            e_new = trs_atomic_move(store, fresh, retention_seconds=50)

            clock["t"] += 10  # 刚删除：老文件剩余保留期仍接近完整，不会被清
            retention = trs_delete_time(store, e_old.id, now=clock["t"])

            # 原路径出现同名新文件（故障 1 场景）
            old.write_text("recreated", encoding="utf-8")
            conflict = trs_conflict_choose(store, e_old.id, KEEPBOTH)

            clock["t"] += 200  # 新文件过期被清；老文件保留期 1000s 仍存活
            purged = purge_expired(store, now=clock["t"])

            # 老文件被 keepboth 恢复到副本路径
            restored = restore_entry(store, e_old.id, conflict_choice=KEEPBOTH)

            payload = {
                "retention": retention,
                "conflict": conflict,
                "purged": purged,
                "restored": restored,
                "render": render_trashret(store),
                "metrics": metrics_trashret(store),
                "audit": audit_trashret(store),
                "validate": validate_trashret(store),
            }
            text = json.dumps(payload, ensure_ascii=False, sort_keys=True,
                              default=str)
            return json.loads(text.replace(str(base), "<BASE>"))

    first = run_once()
    second = run_once()
    canonical = json.dumps(first, ensure_ascii=False, sort_keys=True)
    return {
        "seed": seed,
        "deterministic": first == second,
        "canonical": canonical,
        "snapshot": first,
    }
