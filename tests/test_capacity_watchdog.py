"""
容量线程看门狗 + LIST 客户端超时的测试（不依赖 DB / K8s，可被 pytest 收集）。

对应 issue #65：2026-12-14 hk-001 容量线程挂在无超时的 LIST 上 18h——
try/except 接不住"永不返回"，只能靠 (1) _request_timeout 让挂死变成异常
(2) 容量线程心跳 + watchdog 检出"心跳缺席"。

运行：
    python3 tests/test_capacity_watchdog.py
    pytest tests/test_capacity_watchdog.py
"""
import json
import os
import threading
import time

os.environ.setdefault("MODE", "api")
os.environ.setdefault("DATABASE_URL", "postgresql://unused@localhost/unused")

_SERVER_PY = os.path.join(os.path.dirname(__file__), "..", "server.py")


def _load_server_ns():
    """把 server.py exec 到独立命名空间（注释掉模块级 _init_db），返回命名空间。"""
    src = open(_SERVER_PY, encoding="utf-8").read()
    src = src.replace("\n_init_db()\n", "\n# _init_db()  # neutralized for test\n")
    ns = {"__name__": "server_under_test"}
    exec(compile(src, "server.py", "exec"), ns)  # noqa: S102
    return ns


_NS = _load_server_ns()

# 测试用 KeyboardInterrupt 打断 _capacity_loop 的第二轮（该异常不被
# except Exception 捕获、会穿出线程）；默认 excepthook 会打整屏 traceback，
# 这里换成一行提示。
_orig_excepthook = threading.excepthook
threading.excepthook = lambda args: print(f"  (预期中断: {args.exc_type.__name__})")


# ─── 1. _list_items_raw 传 int 超时 ─────────────────────────

class _FakeResp:
    def __init__(self, items):
        self._data = json.dumps({"items": items}).encode()

    def read(self):
        return self._data


def test_list_items_raw_passes_int_timeout():
    recorded = {}

    def fake_call(**kwargs):
        recorded.update(kwargs)
        return _FakeResp([{"metadata": {"name": "n1"}}])

    out = _NS["_list_items_raw"](fake_call, timeout=60)
    assert recorded["_preload_content"] is False
    # int 超时是硬要求：kubernetes==31.0.0 的 rest.py isinstance 检查
    # 只认 int，float 会被静默忽略（超时完全不生效）
    assert recorded["_request_timeout"] == 60
    assert isinstance(recorded["_request_timeout"], int)
    assert out == [{"metadata": {"name": "n1"}}]


def test_list_items_raw_default_timeout():
    recorded = {}

    def fake_call(**kwargs):
        recorded.update(kwargs)
        return _FakeResp([])

    _NS["_list_items_raw"](fake_call)
    assert recorded["_request_timeout"] == 60


def test_list_items_raw_timeout_raises_through():
    """挂死场景的等价物：调用抛异常（而非永不返回）应穿透 _list_items_raw。"""

    def fake_call(**kwargs):
        raise TimeoutError("simulated half-open connection")

    try:
        _NS["_list_items_raw"](fake_call)
    except TimeoutError:
        pass  # 期望：异常正常抛出，交给上层 except/下一轮重试
    else:
        raise AssertionError("异常未穿透")


# ─── 2. watchdog 巡检逻辑 ──────────────────────────────────

def test_capacity_idle_max_formula():
    # 阈值 = 2 个桶周期 + 120s 余量；CAPACITY_INTERVAL 可被 env 覆盖时同样成立
    assert _NS["_CAPACITY_IDLE_MAX"] == 2 * _NS["_CAPACITY_BUCKET"] + 120
    # 与正常一轮的耗时上界（睡到桶边界 + 采集）之间必须有充分余量
    assert _NS["_CAPACITY_IDLE_MAX"] > _NS["_CAPACITY_BUCKET"] + 60


def test_watchdog_check_healthy():
    _NS["_watcher_heartbeat"] = time.monotonic()
    _NS["_capacity_heartbeat"] = time.monotonic()
    assert _NS["_watchdog_check"](time.monotonic()) is None


def test_watchdog_check_stale_capacity():
    _NS["_watcher_heartbeat"] = time.monotonic()
    # 容量心跳停更超过阈值（挂死形态：无异常、只缺心跳）
    _NS["_capacity_heartbeat"] = time.monotonic() - _NS["_CAPACITY_IDLE_MAX"] - 1
    stale = _NS["_watchdog_check"](time.monotonic())
    assert stale is not None
    assert stale[0] == "capacity"
    assert stale[1] > _NS["_CAPACITY_IDLE_MAX"]


def test_watchdog_check_stale_watcher():
    _NS["_capacity_heartbeat"] = time.monotonic()
    _NS["_watcher_heartbeat"] = time.monotonic() - _NS["_WATCHER_IDLE_MAX"] - 1
    stale = _NS["_watchdog_check"](time.monotonic())
    assert stale is not None
    assert stale[0] == "watcher"


# ─── 3. 容量循环刷新心跳 ───────────────────────────────────

def test_capacity_loop_refreshes_heartbeat():
    """一轮采集后心跳必须刷新——挂死时心跳停更正是 watchdog 的检出信号。"""
    now = time.monotonic()
    _NS["_capacity_heartbeat"] = now - 99999  # 先置为陈旧
    calls = {"n": 0}

    def fake_next_sleep(_now):
        calls["n"] += 1
        if calls["n"] > 1:
            # 第二轮睡前打断循环（KeyboardInterrupt 不被 except Exception 捕获）
            raise KeyboardInterrupt
        return 0

    _NS["_next_capacity_sleep"] = fake_next_sleep
    _NS["_collect_capacity"] = lambda: None

    t = threading.Thread(target=_NS["_capacity_loop"], daemon=True)
    t.start()
    t.join(timeout=5)
    assert not t.is_alive(), "_capacity_loop 未在第二轮前退出"
    # 心跳已被本轮刷新
    assert time.monotonic() - _NS["_capacity_heartbeat"] < 60


def test_capacity_loop_refreshes_heartbeat_even_on_error():
    """采集抛异常时心跳同样要刷新（异常路径不是挂死）。"""
    now = time.monotonic()
    _NS["_capacity_heartbeat"] = now - 99999
    calls = {"n": 0}

    def fake_next_sleep(_now):
        calls["n"] += 1
        if calls["n"] > 1:
            raise KeyboardInterrupt
        return 0

    def boom():
        raise RuntimeError("采集失败")

    _NS["_next_capacity_sleep"] = fake_next_sleep
    _NS["_collect_capacity"] = boom

    t = threading.Thread(target=_NS["_capacity_loop"], daemon=True)
    t.start()
    t.join(timeout=5)
    assert not t.is_alive()
    assert time.monotonic() - _NS["_capacity_heartbeat"] < 60


if __name__ == "__main__":
    failed = 0
    for _name, _fn in sorted(globals().items()):
        if _name.startswith("test_") and callable(_fn):
            try:
                _fn()
                print(f"  PASS {_name}")
            except AssertionError as e:
                failed += 1
                print(f"  FAIL {_name}: {e}")
    print("OK" if not failed else f"{failed} FAILED")
    raise SystemExit(1 if failed else 0)
