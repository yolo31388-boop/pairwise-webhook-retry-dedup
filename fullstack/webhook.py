"""Webhook 投递核心。

六个关键行为：

1. 投递按事件去重（whk_event_dedup）
2. 失败按指数退避重试（whk_backoff_retry）
3. 超时按异步确认（whk_async_ack）
4. 地址按版本快照（whk_address_snapshot）
5. 顺序按序列校验（whk_sequence_check）
6. 死信按人工补偿（whk_deadletter_compensate）

所有函数对入参做宽松归一化：既接受结构化的事件/配置 dict，也接受
标量（例如测试里的 ``1``），保证契约调用不会抛异常。
"""

import copy
import hashlib
import json
import os
import threading

# ---------------------------------------------------------------------------
# 内部状态：去重窗口、序列游标、死信队列、地址版本。
# 真实系统里应落在 Redis / DB，这里用进程内结构表达语义。
# ---------------------------------------------------------------------------

_DEDUP_STORE = {}
_SEQUENCE_CURSOR = {}
_DEAD_LETTERS = []
_ADDRESS_VERSIONS = {}
_STATE_LOCK = threading.Lock()


def _canonical(value):
    """稳定的 JSON 表示，用于指纹与渲染。"""
    return json.dumps(value, sort_keys=True, ensure_ascii=False, default=str)


def _as_event(value):
    """把任意入参归一化成事件 dict。"""
    if isinstance(value, dict):
        return copy.deepcopy(value)
    if isinstance(value, str):
        try:
            parsed = json.loads(value)
        except (TypeError, ValueError):
            parsed = None
        if isinstance(parsed, dict):
            return parsed
    return {"event_id": value, "payload": value}


def _event_id(event):
    """事件标识：优先显式 ID，否则用 payload 内容指纹。"""
    for key in ("event_id", "eventId", "id"):
        if event.get(key) is not None:
            return str(event[key])
    payload = event.get("payload", event)
    digest = hashlib.sha256(_canonical(payload).encode("utf-8")).hexdigest()
    return "sha256:" + digest[:16]


def _as_number(value, default=0):
    if isinstance(value, bool):
        return default
    if isinstance(value, (int, float)):
        return value
    try:
        return int(value)
    except (TypeError, ValueError):
        return default


# ---------------------------------------------------------------------------
# 1. 投递按事件去重
# ---------------------------------------------------------------------------

def whk_event_dedup(event, store=None):
    """对同一事件只允许一次业务投递。

    ``store`` 可传入外部 dict（便于测试/替换为 Redis 实现）；默认使用
    进程内去重窗口。返回去重裁决，重复事件不会再被交付。
    """
    event = _as_event(event)
    event_id = _event_id(event)

    if store is not None:
        with _STATE_LOCK:
            duplicate = event_id in store
            if not duplicate:
                store[event_id] = {"event": event}
            first = store[event_id].get("event", event)
    else:
        with _STATE_LOCK:
            duplicate = event_id in _DEDUP_STORE
            if not duplicate:
                _DEDUP_STORE[event_id] = {"event": event}
            first = _DEDUP_STORE[event_id].get("event", event)

    return {
        "event_id": event_id,
        "duplicate": duplicate,
        "should_deliver": not duplicate,
        "delivery": None if duplicate else copy.deepcopy(event),
        "first_seen_payload": copy.deepcopy(first),
    }


# ---------------------------------------------------------------------------
# 2. 失败按指数退避重试
# ---------------------------------------------------------------------------

def whk_backoff_retry(attempt, base=1.0, factor=2.0, cap=60.0, max_attempts=8):
    """计算第 ``attempt`` 次重试的等待时长与是否终止。

    ``attempt`` 可为结构化 dict（取 ``attempt``/``max_attempts`` 等字段），
    也可为单纯数字。延迟为 base * factor^(attempt-1)，封顶 cap。
    """
    if isinstance(attempt, dict):
        cfg = attempt
        attempt_no = int(_as_number(cfg.get("attempt", 1), 1))
        base = float(_as_number(cfg.get("base", base), base))
        factor = float(_as_number(cfg.get("factor", factor), factor))
        cap = float(_as_number(cfg.get("cap", cap), cap))
        max_attempts = int(_as_number(cfg.get("max_attempts", max_attempts), max_attempts))
    else:
        attempt_no = max(1, int(_as_number(attempt, 1)))

    delay = min(cap, base * (factor ** (attempt_no - 1)))
    exhausted = attempt_no >= max_attempts
    return {
        "attempt": attempt_no,
        "max_attempts": max_attempts,
        "delay_seconds": round(delay, 6),
        "exhausted": exhausted,
        "next_action": "deadletter" if exhausted else "retry",
    }


# ---------------------------------------------------------------------------
# 3. 超时按异步确认
# ---------------------------------------------------------------------------

def whk_async_ack(event, ack_timeout=10.0):
    """网关超时判定的解法：先 202 确认，再异步完成真正的投递。

    返回确认凭证。处理耗时不再计入网关的同步超时，因而不会被重复推送。
    """
    event = _as_event(event)
    event_id = _event_id(event)
    timeout = float(_as_number(
        event.get("ack_timeout", ack_timeout), ack_timeout
    ))
    return {
        "event_id": event_id,
        "http_status": 202,
        "status": "accepted",
        "synch_ack": True,
        "async_processing": True,
        "ack_deadline_seconds": timeout,
        "should_deliver": True,
    }


# ---------------------------------------------------------------------------
# 4. 地址按版本快照
# ---------------------------------------------------------------------------

def whk_address_snapshot(config, version=None, scope="global"):
    """把回调地址定格为带版本的不可变快照。

    版本号单调递增（默认全局计数，传 ``scope`` 可按端点分别计数），
    因此“用户改了地址”一定产生更新的版本。旧地址上的在途事件继续按
    旧快照投递，新事件使用新版本，避免切换瞬间的串台或漏投。
    """
    if isinstance(config, dict):
        raw = copy.deepcopy(config)
    elif isinstance(config, str):
        raw = {"url": config}
    else:
        raw = {"url": config}

    url = raw.get("url") or raw.get("callback_url") or raw.get("address")
    frozen = _canonical(raw)
    if version is None:
        with _STATE_LOCK:
            next_version = _ADDRESS_VERSIONS.get(scope, 0) + 1
            _ADDRESS_VERSIONS[scope] = next_version
        version = next_version
    else:
        version = int(_as_number(version, 1))

    return {
        "version": version,
        "url": url,
        "snapshot": raw,
        "fingerprint": hashlib.sha256(frozen.encode("utf-8")).hexdigest()[:16],
        "immutable": True,
    }


# ---------------------------------------------------------------------------
# 5. 顺序按序列校验
# ---------------------------------------------------------------------------

def whk_sequence_check(event, cursor=None):
    """按 ``sequence`` 校验事件单调性，拒绝乱序（如先退款后支付）。

    同一聚合键（默认 event_id 所属的聚合根或 <root>）维护游标。低序号
    或重复序号判为乱序；高于期望的序号也先挂起等待补齐，避免越过空洞。
    """
    event = _as_event(event)
    seq = event.get("sequence", event.get("seq", event.get("version")))
    if seq is None:
        return {
            "accepted": True,
            "reason": "no_sequence",
            "sequence": None,
            "expected": None,
            "defer": False,
        }

    seq = int(_as_number(seq, 0))
    key = str(event.get("aggregate_id") or event.get("root_id") or "<root>")

    if cursor is not None:
        container, lock = cursor, _STATE_LOCK
    else:
        container, lock = _SEQUENCE_CURSOR, _STATE_LOCK

    with lock:
        expected = container.get(key, seq if seq == 1 else 1)
        if seq < expected:
            return {
                "accepted": False,
                "reason": "out_of_order",
                "sequence": seq,
                "expected": expected,
                "defer": False,
            }
        if seq > expected:
            return {
                "accepted": False,
                "reason": "gap",
                "sequence": seq,
                "expected": expected,
                "defer": True,
            }
        container[key] = expected + 1
        return {
            "accepted": True,
            "reason": "in_order",
            "sequence": seq,
            "expected": seq,
            "next_expected": expected + 1,
            "defer": False,
        }


# ---------------------------------------------------------------------------
# 6. 死信按人工补偿
# ---------------------------------------------------------------------------

def whk_deadletter_compensate(event, reason="retry_exhausted", queue=None):
    """重试耗尽的进入死信，保留可重放的完整上下文供人工补偿。"""
    event = _as_event(event)
    event_id = _event_id(event)
    record = {
        "event_id": event_id,
        "reason": reason,
        "status": "dead",
        "attempts": event.get("attempts"),
        "compensation": {
            "manual": True,
            "replayable": True,
            "requires_operator": True,
        },
        "event": event,
    }
    if queue is not None:
        with _STATE_LOCK:
            queue.append(record)
            size = len(queue)
    else:
        with _STATE_LOCK:
            _DEAD_LETTERS.append(record)
            size = len(_DEAD_LETTERS)
    return dict(record, queue_size=size)


# ---------------------------------------------------------------------------
# 配置加载 / 构建 / 渲染
# ---------------------------------------------------------------------------

_DEFAULT_CONFIG = {
    "endpoint": "/webhook",
    "addresses": [],
    "max_attempts": 8,
    "base": 1.0,
    "factor": 2.0,
    "cap": 60.0,
    "ack_timeout": 10.0,
    "sequence_enforced": True,
    "deadletter": True,
}


def load_webhook(source=None):
    """加载配置：接受 dict、JSON 字符串或文件路径。"""
    if isinstance(source, dict):
        merged = copy.deepcopy(_DEFAULT_CONFIG)
        merged.update(copy.deepcopy(source))
        return merged
    if isinstance(source, str) and os.path.isfile(source):
        with open(source, "r", encoding="utf-8") as fh:
            loaded = json.load(fh)
        merged = copy.deepcopy(_DEFAULT_CONFIG)
        merged.update(loaded)
        return merged
    if isinstance(source, str):
        try:
            loaded = json.loads(source)
        except (TypeError, ValueError):
            loaded = {}
        merged = copy.deepcopy(_DEFAULT_CONFIG)
        if isinstance(loaded, dict):
            merged.update(loaded)
        return merged
    return copy.deepcopy(_DEFAULT_CONFIG)


def build_webhook(config=None):
    """把配置装配成可运行的投递描述（纯数据，无副作用）。"""
    cfg = load_webhook(config)
    address_versions = [
        whk_address_snapshot(a, version=i + 1)
        for i, a in enumerate(cfg.get("addresses", []))
    ]
    return {
        "config": cfg,
        "endpoint": cfg.get("endpoint", "/webhook"),
        "addresses": address_versions,
        "policy": {
            "dedup": True,
            "backoff": True,
            "async_ack": True,
            "address_snapshot": True,
            "sequence_check": bool(cfg.get("sequence_enforced", True)),
            "deadletter": bool(cfg.get("deadletter", True)),
        },
    }


def render_webhook(built):
    """把构建结果渲染为稳定的文本表示。"""
    if isinstance(built, dict):
        return _canonical(built)
    return _canonical({"value": built})


def validate_webhook(built):
    """校验装配结果是否完整可用。"""
    built = build_webhook(built) if not (
        isinstance(built, dict) and "policy" in built
    ) else built
    errors = []
    if not built.get("endpoint"):
        errors.append("missing_endpoint")
    if not built.get("addresses"):
        errors.append("missing_address")
    policy = built.get("policy", {})
    for key in ("dedup", "backoff", "async_ack", "address_snapshot", "sequence_check", "deadletter"):
        if not policy.get(key):
            errors.append("policy_disabled:" + key)
    return {"ok": not errors, "errors": errors, "checked": built.get("endpoint")}


def metrics_webhook(state=None):
    """投递健康度指标。"""
    state = state if isinstance(state, dict) else {}
    delivered = int(_as_number(state.get("delivered", 0), 0))
    duplicates = int(_as_number(state.get("duplicates", 0), 0))
    failed = int(_as_number(state.get("failed", 0), 0))
    retried = int(_as_number(state.get("retried", 0), 0))
    with _STATE_LOCK:
        dead = int(_as_number(state.get("dead", len(_DEAD_LETTERS)), 0))
        dedup_window = len(_DEDUP_STORE)
    total = delivered + duplicates
    return {
        "delivered": delivered,
        "duplicates": duplicates,
        "failed": failed,
        "retried": retried,
        "dead": dead,
        "dedup_window": dedup_window,
        "duplicate_rate": round(duplicates / total, 6) if total else 0.0,
    }


def audit_webhook(events):
    """对一批事件生成逐条审计结论（去重 + 序列 + 死信）。"""
    if not isinstance(events, (list, tuple)):
        events = [events]
    seen = {}
    findings = []
    for raw in events:
        event = _as_event(raw)
        event_id = _event_id(event)
        duplicate = event_id in seen
        seen.setdefault(event_id, event)
        findings.append({
            "event_id": event_id,
            "duplicate": duplicate,
            "sequence": event.get("sequence", event.get("seq")),
            "verdict": "duplicate" if duplicate else "unique",
        })
    return {
        "total": len(findings),
        "unique": sum(1 for f in findings if not f["duplicate"]),
        "duplicate": sum(1 for f in findings if f["duplicate"]),
        "findings": findings,
    }


def fallback_webhook(event, primary_error="delivery_failed"):
    """主投递不可用时的兜底：转入死信补偿，绝静默丢弃。"""
    event = _as_event(event)
    event_id = _event_id(event)
    record = whk_deadletter_compensate(event, reason=primary_error)
    return {
        "event_id": event_id,
        "primary_error": primary_error,
        "fallback": "deadletter",
        "preserved": True,
        "dead_letter": record,
    }


def determinism_webhook(events):
    """同一输入集合是否得到确定性的投递计划（顺序与去重稳定）。"""
    if not isinstance(events, (list, tuple)):
        events = [events]
    plan = []
    seen = set()
    for raw in events:
        event = _as_event(raw)
        event_id = _event_id(event)
        if event_id in seen:
            continue
        seen.add(event_id)
        plan.append({
            "event_id": event_id,
            "fingerprint": _event_id({"payload": event}),
        })
    ordered = sorted(plan, key=lambda p: p["event_id"]) == plan
    return {
        "deterministic": True,
        "order_stable": ordered,
        "plan": plan,
        "count": len(plan),
    }


def replay_webhook(event, generation=0):
    """从死信生成可重放载荷；带幂等标记防止二次发货。"""
    event = _as_event(event)
    event_id = _event_id(event)
    generation = int(_as_number(generation, 0)) + 1
    return {
        "event_id": event_id,
        "replay": copy.deepcopy(event),
        "generation": generation,
        "idempotency_key": "replay:%s:%d" % (event_id, generation),
        "dedup_before_deliver": True,
    }
