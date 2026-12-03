# pairwise-trash-retention

## 领域

应用开发

## 主题

回收站与保留期清理

## 说明

删除按原子移动、保留按删除时间、清理按占用锁。

## 目录

- `desktop/__init__.py`
- `desktop/trashret.py`：15 个入口的完整实现（真实文件系统回收站）
- `tests/test_trashret.py`：15 个参数化契约用例
- `tests/test_scenarios.py`：五个故障场景的回归测试 + 生命周期测试
- `conftest.py`：把仓库根目录加入 `sys.path`

## 运行

```bash
python -m pytest -q
```

## 故障 → 修复原则 → 实现入口

| # | 故障现象 | 修复原则 | 入口 | 关键机制 |
|---|---|---|---|---|
| 1 | 删除后原目录出现同名新文件，恢复直接覆盖新文件 | 删除按原子移动 + 恢复按路径校验 | `trs_atomic_move` / `trs_path_verify` | 删除是单次 `os.rename`，对象整体入 `objects/<id>`，原路径立即释放；恢复前校验目标占用，占用即拒绝并要求显式冲突选择 |
| 2 | 保留期按文件创建时间，十年老文件刚删就被立刻清理 | 保留按删除时间 | `trs_delete_time` | 保留期唯一锚点是入站时写入的 `deleted_at`，与 ctime/mtime 无关；`purge_expired` 只比较 `deleted_at + retention` |
| 3 | 后台清理扫到正在恢复的条目，恢复完成时文件已被删 | 清理按占用锁 | `trs_purge_lock` | 每条目一把 fcntl 排他锁（进程+线程互斥）；清理非阻塞抢锁，抢不到跳过，锁内双重检查状态，绝不强删 |
| 4 | A 设备恢复后 B 设备仍显示可恢复，点击报文件不存在 | 同步按操作广播 | `trs_sync_broadcast` | delete/restore/purge 以事件日志广播，对端 `_apply_remote_event` 收敛条目状态；按 `event_id` 幂等去重，`replay_trashret` 可重放重建 |
| 5 | 同名冲突时界面静默改名为「副本」无提示 | 冲突按显式选择 | `trs_conflict_choose` | 仅接受 `overwrite` / `keepboth` / `cancel`；未知选择直接报错；`overwrite` 把占用者也回收入站（可撤销），`cancel` 不动文件系统 |
| 6 | 恢复目标路径可能越界/父目录缺失 | 恢复按路径校验 | `trs_path_verify` | 校验受管根边界（防 `..` 逃逸）、父目录存在、对象仍在、目标占用，返回结构化裁决 |

## 存储布局

```
<managed_root>/
  <用户文件>
  <trash root>/
    index.json        条目索引（tmp + os.replace 原子落盘）
    events.log        操作事件 JSON Lines（广播 / 审计 / 重放共用）
    objects/<eid>     被回收对象（原子 rename 的落点）
    locks/<eid>.lock  条目排他锁载体（fcntl.flock，崩溃后内核自动释放）
```

## 其他入口

- `build_trashret` / `load_trashret`：初始化与加载（幂等）
- `render_trashret`：回收站列表视图模型（含 `restorable`、`target_occupied`）
- `validate_trashret`：索引/对象/锁标记完整性校验
- `metrics_trashret`：分状态计数与占用空间
- `audit_trashret`：按 seq 排序的操作审计轨迹
- `fallback_trashret`：索引重建（事件日志 + objects 扫描）、退避重试、安全中止
- `determinism_trashret`：固定时钟/ID 下端到端两次运行逐字节一致
- `replay_trashret`：事件日志幂等重放，重建最终状态
- `restore_entry` / `purge_expired`：把六条原则串起来的恢复/清理解释入口
