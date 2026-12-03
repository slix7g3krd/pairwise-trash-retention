import pytest
import desktop.trashret as mod

CASES = [
    ("trs_atomic_move", (1,)),
    ("trs_delete_time", (1,)),
    ("trs_purge_lock", (1,)),
    ("trs_sync_broadcast", (1,)),
    ("trs_conflict_choose", (1,)),
    ("trs_path_verify", (1,)),
    ("load_trashret", (1,)),
    ("build_trashret", (1,)),
    ("render_trashret", (1,)),
    ("validate_trashret", (1,)),
    ("metrics_trashret", (1,)),
    ("audit_trashret", (1,)),
    ("fallback_trashret", (1,)),
    ("determinism_trashret", (1,)),
    ("replay_trashret", (1,)),
]

@pytest.mark.parametrize("fn_name,args", CASES)
def test_contract(fn_name, args):
    fn = getattr(mod, fn_name)
    assert fn(*args) is not None
