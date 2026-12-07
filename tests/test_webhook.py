import pytest
import fullstack.webhook as mod

CASES = [
    ("whk_event_dedup", (1,)),
    ("whk_backoff_retry", (1,)),
    ("whk_async_ack", (1,)),
    ("whk_address_snapshot", (1,)),
    ("whk_sequence_check", (1,)),
    ("whk_deadletter_compensate", (1,)),
    ("load_webhook", (1,)),
    ("build_webhook", (1,)),
    ("render_webhook", (1,)),
    ("validate_webhook", (1,)),
    ("metrics_webhook", (1,)),
    ("audit_webhook", (1,)),
    ("fallback_webhook", (1,)),
    ("determinism_webhook", (1,)),
    ("replay_webhook", (1,)),
]

@pytest.mark.parametrize("fn_name,args", CASES)
def test_contract(fn_name, args):
    fn = getattr(mod, fn_name)
    assert fn(*args) is not None
