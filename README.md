# pairwise-trash-retention

## 领域

应用开发

## 主题

回收站与保留期清理

## 说明

删除按原子移动、保留按删除时间、清理按占用锁。

## 目录

- `desktop/__init__.py`
- `desktop/trashret.py`：15 个待实现函数，当前全部抛出 `NotImplementedError`
- `tests/test_trashret.py`：15 个参数化用例
- `conftest.py`：把仓库根目录加入 `sys.path`

## 运行

```bash
python -m pytest -q
```

初始状态：15 个用例全部失败。
