"""
启动顺序回归测试（不依赖 DB / K8s）：watchdog 必须先于 `_initial_scan()` 启动。

运行：
    python3 tests/test_startup_order.py      # 直接跑，全绿打印 OK
    pytest tests/test_startup_order.py

背景（#55，2026-12-10 事故）：`_initial_scan()` 的 `list_pod_for_all_namespaces()`
曾无超时，远端集群 API 半开时主线程永久阻塞。若 `_watcher_watchdog` 在其后启动，
此刻进程里只剩一个卡在 socket read 的主线程，无任何自愈路径——5 个 collector 静默
4.5h。本测试锁住顺序，防止回归。

注：K8s LIST 后来已统一加 `_request_timeout`（#66/#65），但 `_load_uids_from_db`
（慢 DB 查询）等启动段仍可能长时间阻塞，watchdog 先启动的顺序约束依旧成立。
`__main__` 块无法直接调用，故做源码级顺序断言（与其它测试的 exec 手法互补）。
"""
import os
import re

_SERVER_PY = os.path.join(os.path.dirname(__file__), "..", "server.py")


def _main_block() -> str:
    """取出 server.py 的 `if __name__ == "__main__":` 块（到文件末尾）。"""
    src = open(_SERVER_PY, encoding="utf-8").read()
    idx = src.index('if __name__ == "__main__":')
    return src[idx:]


def _pos(block: str, pattern: str) -> int:
    m = re.search(pattern, block, re.MULTILINE)
    assert m, f"未在 __main__ 块中找到 {pattern!r}"
    return m.start()


def test_watchdog_starts_before_initial_scan():
    block = _main_block()
    watchdog = _pos(block, r'target=_watcher_watchdog')
    load_uids = _pos(block, r'_load_uids_from_db\(\)\s*$')
    scan = _pos(block, r'^\s*_initial_scan\(\)\s*$')
    assert watchdog < load_uids, (
        "watchdog 必须早于 _load_uids_from_db() 启动：DB 不可达同样会让主线程阻塞"
    )
    assert watchdog < scan, "watchdog 必须早于 _initial_scan() 启动（#55）"


def test_watchdog_started_before_watcher_thread():
    """watchdog 与 watcher 都在 collector 分支内，且 watchdog 只启动一次。"""
    block = _main_block()
    assert block.count('target=_watcher_watchdog') == 1, "watchdog 应恰好启动一次"
    assert _pos(block, r'target=_watcher_watchdog') < _pos(block, r'target=_watch_loop')


if __name__ == "__main__":
    tests = [v for k, v in sorted(globals().items()) if k.startswith("test_") and callable(v)]
    for t in tests:
        t()
        print(f"  PASS  {t.__name__}")
    print(f"\n{len(tests)} tests passed ✅")
