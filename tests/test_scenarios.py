"""五个真实故障场景的回归测试 + 六条修复原则的行为验证。"""

import json
import os
import threading
import time
from pathlib import Path

import pytest

import desktop.trashret as mod
from desktop.trashret import (
    TrashStore, TrashLockError, TrashPathError, TrashError,
    trs_atomic_move, trs_delete_time, trs_purge_lock,
    trs_sync_broadcast, trs_conflict_choose, trs_path_verify,
    build_trashret, load_trashret, render_trashret, validate_trashret,
    metrics_trashret, audit_trashret, fallback_trashret,
    determinism_trashret, replay_trashret, restore_entry, purge_expired,
    OVERWRITE, KEEPBOTH, CANCEL, STATE_TRASHED, STATE_RESTORED, STATE_PURGED,
)


class Clock:
    """可控时钟。"""

    def __init__(self, start=1_000_000.0):
        self.t = start

    def __call__(self):
        return self.t

    def advance(self, dt):
        self.t += dt


@pytest.fixture()
def env(tmp_path):
    clock = Clock()
    store = build_trashret(tmp_path / "trash", device_id="dev-A", clock=clock)
    docs = tmp_path / "docs"
    docs.mkdir()
    return tmp_path, store, docs, clock


# ---------------------------------------------------------------------------
# 故障 1 / 原则 1、6：原子移动 + 路径校验，恢复不得覆盖同名新文件
# ---------------------------------------------------------------------------

class TestAtomicMoveAndPathVerify:
    def test_delete_is_single_atomic_move_and_releases_origin(self, env):
        root, store, docs, _ = env
        f = docs / "a.txt"
        f.write_text("v1", encoding="utf-8")

        entry = trs_atomic_move(store, f)

        # 原路径一次系统调用后即释放，对象整体位于 objects/ 下
        assert not f.exists()
        assert Path(entry.object_path).read_text(encoding="utf-8") == "v1"
        assert entry.state == STATE_TRASHED

    def test_restore_does_not_silently_overwrite_new_same_name_file(self, env):
        root, store, docs, _ = env
        f = docs / "a.txt"
        f.write_text("v1", encoding="utf-8")
        entry = trs_atomic_move(store, f)

        # 用户删除后，原目录被同名新文件占用
        f.write_text("v2-brand-new", encoding="utf-8")

        verdict = trs_path_verify(store, entry.id)
        assert verdict["target_occupied"] is True
        assert verdict["ok"] is False

        # 无显式冲突选择时，恢复必须被拒绝，新文件原样保留
        with pytest.raises(TrashPathError):
            restore_entry(store, entry.id)
        assert f.read_text(encoding="utf-8") == "v2-brand-new"

    def test_path_escape_blocked(self, env):
        root, store, docs, _ = env
        f = docs / "a.txt"
        f.write_text("x", encoding="utf-8")
        entry = trs_atomic_move(store, f)

        outside = root / ".." / "escape.txt"
        verdict = trs_path_verify(store, entry.id, target=outside)
        assert verdict["within_root"] is False
        assert verdict["ok"] is False
        with pytest.raises(TrashPathError):
            restore_entry(store, entry.id, target=outside)

    def test_restore_missing_object_reports_clean_error(self, env):
        root, store, docs, _ = env
        f = docs / "a.txt"
        f.write_text("x", encoding="utf-8")
        entry = trs_atomic_move(store, f)
        Path(entry.object_path).unlink()  # 模拟对象已被其他设备清理

        verdict = trs_path_verify(store, entry.id)
        assert verdict["object_exists"] is False
        assert verdict["ok"] is False


# ---------------------------------------------------------------------------
# 故障 2 / 原则 2：保留期按删除时间，老文件刚删不会被立刻清理
# ---------------------------------------------------------------------------

class TestDeleteTimeRetention:
    def test_retention_anchored_on_deleted_at_not_birth_time(self, env):
        root, store, docs, clock = env
        old = docs / "十年老文件.txt"
        old.write_text("ancient", encoding="utf-8")
        os.utime(old, (1.0, 1.0))  # ctime/mtime 极早

        entry = trs_atomic_move(store, old, retention_seconds=100)
        info = trs_delete_time(store, entry.id, now=clock())

        # 锚点是删除时刻而非创建时间：剩余保留期接近完整 100s
        assert info["deleted_at"] == clock()
        assert info["remaining_seconds"] == pytest.approx(100.0)
        assert info["expired"] is False

    def test_purge_keeps_newly_deleted_old_file(self, env):
        root, store, docs, clock = env
        old = docs / "old.txt"
        old.write_text("ancient", encoding="utf-8")
        os.utime(old, (1.0, 1.0))
        entry = trs_atomic_move(store, old, retention_seconds=100)

        purged = purge_expired(store, now=clock() + 10)
        assert purged == []  # 刚删除，绝不能被立刻清理
        assert store.get_entry(entry.id).state == STATE_TRASHED

        purged = purge_expired(store, now=clock() + 200)
        assert purged == [entry.id]
        assert store.get_entry(entry.id).state == STATE_PURGED
        assert not Path(entry.object_path).exists()


# ---------------------------------------------------------------------------
# 故障 3 / 原则 3：清理按占用锁，恢复中的条目不会被清理任务删掉
# ---------------------------------------------------------------------------

class TestPurgeLock:
    def test_purge_skips_locked_entry_while_restoring(self, env):
        root, store, docs, clock = env
        f = docs / "a.txt"
        f.write_text("x", encoding="utf-8")
        entry = trs_atomic_move(store, f, retention_seconds=10)
        clock.advance(100)  # 已过期

        entered = threading.Event()
        release = threading.Event()

        def hold_lock_during_restore():
            with trs_purge_lock(store, entry.id):
                entered.set()
                release.wait(timeout=5)

        t = threading.Thread(target=hold_lock_during_restore)
        t.start()
        entered.wait(timeout=5)
        try:
            # 清理任务恰好扫到正在恢复的条目：拿不到锁 -> 跳过，文件保留
            purged = purge_expired(store, now=clock())
            assert purged == []
            assert Path(entry.object_path).exists()
            assert store.get_entry(entry.id).state == STATE_TRASHED
        finally:
            release.set()
            t.join()

        # 锁释放后下一轮清理正常执行
        purged = purge_expired(store, now=clock())
        assert purged == [entry.id]

    def test_nonblocking_lock_raises_when_contended(self, env):
        root, store, docs, _ = env
        f = docs / "a.txt"
        f.write_text("x", encoding="utf-8")
        entry = trs_atomic_move(store, f)
        with trs_purge_lock(store, entry.id):
            with pytest.raises(TrashLockError):
                with trs_purge_lock(store, entry.id, blocking=False):
                    pass


# ---------------------------------------------------------------------------
# 故障 4 / 原则 4：同步按操作广播，对端状态收敛、无幽灵条目
# ---------------------------------------------------------------------------

class TestSyncBroadcast:
    def test_restore_broadcast_makes_peer_drop_restorable_view(self, tmp_path):
        clock = Clock()
        store_a = build_trashret(tmp_path / "A" / "trash", device_id="dev-A",
                                 clock=clock, managed_root=tmp_path)
        store_b = build_trashret(tmp_path / "B" / "trash", device_id="dev-B",
                                 clock=clock, managed_root=tmp_path)
        docs = tmp_path / "docs"
        docs.mkdir()
        f = docs / "a.txt"
        f.write_text("x", encoding="utf-8")

        # 两台设备各有一份回收站：删除事件双向广播
        entry = trs_atomic_move(store_a, f)
        trs_sync_broadcast(store_a,
                           {"op": "delete", "entry_id": entry.id,
                            "origin": entry.origin, "deleted_at": entry.deleted_at,
                            "retention_seconds": entry.retention_seconds},
                           peers=[store_b])
        assert store_b.get_entry(entry.id).state == STATE_TRASHED

        # A 设备恢复，事件广播到 B
        result = restore_entry(store_a, entry.id, peers=[store_b])
        assert result["status"] == "restored"
        assert store_b.get_entry(entry.id).state == STATE_RESTORED

        # B 的界面不再展示可恢复
        b_rows = [r for r in render_trashret(store_b) if r["id"] == entry.id]
        assert b_rows and b_rows[0]["restorable"] is False

    def test_broadcast_is_idempotent(self, tmp_path):
        clock = Clock()
        a = build_trashret(tmp_path / "A", device_id="dev-A", clock=clock,
                           managed_root=tmp_path)
        b = build_trashret(tmp_path / "B", device_id="dev-B", clock=clock,
                           managed_root=tmp_path)
        event = {"op": "purge", "entry_id": "e1", "purged_at": clock(),
                 "event_id": "dev-A-1", "seq": 1, "ts": clock(),
                 "device_id": "dev-A"}
        first = trs_sync_broadcast(a, event, peers=[b])
        second = trs_sync_broadcast(a, event, peers=[b])
        assert first["delivered"][0]["applied"] is True
        assert second["delivered"][0]["applied"] is False
        # 事件日志没有重复行
        assert len([e for e in b.read_events() if e.get("event_id") == "dev-A-1"]) == 1


# ---------------------------------------------------------------------------
# 故障 5 / 原则 5：冲突按显式选择，禁止静默改名「副本」
# ---------------------------------------------------------------------------

class TestConflictChoose:
    def test_unknown_or_missing_choice_rejected(self, env):
        root, store, docs, _ = env
        f = docs / "a.txt"
        f.write_text("v1", encoding="utf-8")
        entry = trs_atomic_move(store, f)
        f.write_text("v2", encoding="utf-8")

        with pytest.raises(TrashError):
            trs_conflict_choose(store, entry.id, "随便改个名")
        # 缺省选择也不允许
        with pytest.raises(TrashError):
            trs_conflict_choose(store, entry.id, None)

    def test_cancel_changes_nothing(self, env):
        root, store, docs, _ = env
        f = docs / "a.txt"
        f.write_text("v1", encoding="utf-8")
        entry = trs_atomic_move(store, f)
        f.write_text("v2", encoding="utf-8")

        decision = trs_conflict_choose(store, entry.id, CANCEL)
        assert decision["action"] == "cancelled"
        result = restore_entry(store, entry.id, conflict_choice=CANCEL)
        assert result["status"] == "cancelled"
        assert f.read_text(encoding="utf-8") == "v2"
        assert store.get_entry(entry.id).state == STATE_TRASHED

    def test_keepboth_uses_explicit_copy_name_and_keeps_occupant(self, env):
        root, store, docs, _ = env
        f = docs / "a.txt"
        f.write_text("v1", encoding="utf-8")
        entry = trs_atomic_move(store, f)
        f.write_text("v2", encoding="utf-8")

        result = restore_entry(store, entry.id, conflict_choice=KEEPBOTH)
        assert result["status"] == "restored"
        assert f.read_text(encoding="utf-8") == "v2"  # 占用者原地保留
        copy = docs / "a (副本).txt"
        assert copy.read_text(encoding="utf-8") == "v1"
        assert store.get_entry(entry.id).state == STATE_RESTORED

    def test_overwrite_recycles_occupant_instead_of_destroying_it(self, env):
        root, store, docs, _ = env
        f = docs / "a.txt"
        f.write_text("v1", encoding="utf-8")
        entry = trs_atomic_move(store, f)
        f.write_text("v2", encoding="utf-8")

        result = restore_entry(store, entry.id, conflict_choice=OVERWRITE)
        assert result["status"] == "restored"
        assert f.read_text(encoding="utf-8") == "v1"
        # 被覆盖的占用者自身也进了回收站，可审计可撤销
        entries = list(store.read_index().values())
        occupant = [e for e in entries if e.id != entry.id][0]
        assert Path(occupant.object_path).read_text(encoding="utf-8") == "v2"


# ---------------------------------------------------------------------------
# 生命周期入口：load/render/validate/metrics/audit/fallback/determinism/replay
# ---------------------------------------------------------------------------

class TestLifecycle:
    def test_load_roundtrip(self, tmp_path):
        clock = Clock()
        store = build_trashret(tmp_path / "trash", device_id="dev-X", clock=clock)
        docs = tmp_path / "docs"
        docs.mkdir()
        f = docs / "a.txt"
        f.write_text("hello", encoding="utf-8")
        trs_atomic_move(store, f)

        again = load_trashret(tmp_path / "trash", device_id="dev-X", clock=clock)
        rows = render_trashret(again)
        assert len(rows) == 1 and rows[0]["restorable"] is True
        assert metrics_trashret(again)["by_state"][STATE_TRASHED] == 1

    def test_validate_detects_missing_and_orphan(self, tmp_path):
        clock = Clock()
        store = build_trashret(tmp_path / "trash", device_id="dev-X", clock=clock)
        docs = tmp_path / "docs"
        docs.mkdir()
        f = docs / "a.txt"
        f.write_text("x", encoding="utf-8")
        entry = trs_atomic_move(store, f)

        # 对象丢失
        Path(entry.object_path).unlink()
        report = validate_trashret(store)
        assert report["ok"] is False
        assert entry.id in report["missing_objects"]

        # 孤儿对象
        (store.objects_dir / "ghost").write_text("g", encoding="utf-8")
        report = validate_trashret(store)
        assert "ghost" in report["orphan_objects"]

    def test_audit_trail_ordered(self, env):
        root, store, docs, clock = env
        f1, f2 = docs / "a.txt", docs / "b.txt"
        f1.write_text("a", encoding="utf-8")
        f2.write_text("b", encoding="utf-8")
        e1 = trs_atomic_move(store, f1)
        e2 = trs_atomic_move(store, f2)
        restore_entry(store, e1.id)

        trail = audit_trashret(store)
        ops = [(e["op"], e["entry_id"]) for e in trail]
        assert ops == [("delete", e1.id), ("delete", e2.id), ("restore", e1.id)]
        assert all(e["event_id"] for e in trail)

    def test_fallback_rebuild_index_from_events(self, tmp_path):
        clock = Clock()
        store = build_trashret(tmp_path / "trash", device_id="dev-X", clock=clock)
        docs = tmp_path / "docs"
        docs.mkdir()
        f = docs / "a.txt"
        f.write_text("x", encoding="utf-8")
        entry = trs_atomic_move(store, f)

        store.index_path.unlink()  # 索引损坏/丢失
        rebuilt = fallback_trashret(store, "rebuild_index")
        assert rebuilt["rebuilt"] == 1
        assert entry.id in store.read_index()

    def test_replay_reconstructs_final_state(self, tmp_path):
        clock = Clock()
        store = build_trashret(tmp_path / "trash", device_id="dev-X", clock=clock)
        docs = tmp_path / "docs"
        docs.mkdir()
        f1, f2 = docs / "a.txt", docs / "b.txt"
        f1.write_text("a", encoding="utf-8")
        f2.write_text("b", encoding="utf-8")
        e1 = trs_atomic_move(store, f1)
        e2 = trs_atomic_move(store, f2, retention_seconds=60)
        restore_entry(store, e1.id)
        clock.advance(9999)  # 超过 e2 的 60s 保留期；e1 已恢复不受影响
        purge_expired(store, now=clock())
        events = store.read_events()

        fresh = build_trashret(tmp_path / "replay", device_id="dev-Y", clock=clock)
        replay_trashret(fresh, events=events)
        states = {eid: e.state for eid, e in fresh.read_index().items()}
        assert states[e1.id] == STATE_RESTORED
        assert states[e2.id] == STATE_PURGED

        # 重放幂等：再来一遍状态不变、事件不重复
        replay_trashret(fresh, events=events)
        assert len(fresh.read_events()) == len(events)

    def test_determinism(self):
        out = determinism_trashret(42)
        assert out["deterministic"] is True
        again = determinism_trashret(42)
        assert again["canonical"] == out["canonical"]
        # 确定性场景覆盖了全部关键操作
        ops = {e["op"] for e in out["snapshot"]["audit"]}
        assert {"delete", "restore", "purge"} <= ops
