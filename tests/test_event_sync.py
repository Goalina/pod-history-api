# Pod Event 归档（event_history）的单元测试。
#
# 与 test_binding_sync.py 同一做法：把 server.py exec 到独立命名空间（注释掉
# 模块级 _init_db），只测纯逻辑 + fake API/DB，不依赖真实 K8s / Postgres。
#
# 运行：
#     python3 tests/test_event_sync.py      # 直接跑，全绿打印 OK
#     pytest tests/test_event_sync.py
#
# 覆盖：
# 1. 白名单：^\d+-pod$ / ^lease-env- 入库，-workflow、SKIP_NS、非 Pod 拒绝
# 2. 时间戳：lastTimestamp/firstTimestamp 为 null 时回退 eventTime；零值拒绝；
#    Z / +08:00 统一归一成 +00:00
# 3. _event_sync_once：分页拉全、阈值跳过不写、commit 后才推进状态、整轮驱逐
# 4. _event_page：显式 release_conn
# 5. _watchdog_check：event 线程心跳缺席被检出
# 6. _cleanup_old_events：分批 DELETE 到不足一批为止
# 7. query_events：时间窗谓词 / tiebreak / SKIP_NS / limit-offset
import json
import os

os.environ.setdefault("MODE", "api")
os.environ.setdefault("DATABASE_URL", "postgresql://unused@localhost/unused")

_SERVER_PY = os.path.join(os.path.dirname(__file__), "..", "server.py")


def _load_server_ns():
    src = open(_SERVER_PY, encoding="utf-8").read()
    src = src.replace("\n_init_db()\n", "\n# _init_db()  # neutralized for test\n")
    ns = {"__name__": "server_under_test"}
    exec(compile(src, "server.py", "exec"), ns)  # noqa: S102
    return ns


def _ev(name, ns="ci", kind="Pod", uid="uid-1", last=None, first=None,
        event_time=None, count=1, reason="FailedScheduling", typ="Warning",
        creation="2026-12-15T10:00:00Z", message="msg"):
    return {
        "metadata": {"uid": uid, "creationTimestamp": creation},
        "involvedObject": {"kind": kind, "name": name, "namespace": ns,
                           "uid": ("pod-" + uid) if uid else ""},
        "type": typ, "reason": reason, "message": message,
        "count": count, "lastTimestamp": last, "firstTimestamp": first,
        "eventTime": event_time,
    }


# ── 1. 白名单 ────────────────────────────────────────────────────────────
def test_whitelist_accepts_only_configured_patterns():
    ns = _load_server_ns()
    ok = ["1582337754756571143-pod",
          "lease-env-fe6c0-480658cdc2ddd2cc17a934b6e40b96b3-main-0"]
    for name in ok:
        assert ns["_event_record"](_ev(name, uid=name), "cn12-001"), name
    for name in ["runner-abc-workflow", "linux-aarch64-x-listener",
                 "1582337754756571143-podx", "x1582337754756571143-pod"]:
        assert ns["_event_record"](_ev(name), "cn12-001") is None, name


def test_whitelist_rejects_skip_ns_and_non_pod():
    ns = _load_server_ns()
    assert ns["_event_record"](_ev("1-pod", ns="kube-system"), "c") is None
    assert ns["_event_record"](_ev("1-pod", kind="ResourceBinding"), "c") is None


# ── 2. 时间戳回退 / 归一化 ───────────────────────────────────────────────
def test_timestamp_falls_back_to_event_time_when_both_null():
    ns = _load_server_ns()
    rec = ns["_event_record"](
        _ev("1-pod", last=None, first=None,
            event_time="2026-12-15T03:32:35.650654Z"), "c")
    assert rec, "eventTime 有值时必须入库，不能被 null 老字段判成缺失"
    assert rec["first_seen"].endswith("+00:00")
    assert "Z" not in rec["first_seen"]
    assert rec["last_seen"] >= rec["first_seen"]


def test_zero_value_timestamp_is_rejected():
    ns = _load_server_ns()
    rec = ns["_event_record"](
        _ev("1-pod", last="0001-01-01T00:00:00Z",
            first="0001-01-01T00:00:00Z",
            event_time=None, creation="2026-12-15T10:00:00Z"), "c")
    assert rec["first_seen"].startswith("2026-12-15"), rec["first_seen"]
    # 所有候选都是零值 → 丢弃，不产生 year-1 行
    assert ns["_event_record"](_ev("1-pod", last="0001-01-01T00:00:00Z",
                                   first="0001-01-01T00:00:00Z",
                                   event_time="0001-01-01T00:00:00Z",
                                   creation="0001-01-01T00:00:00Z"), "c") is None


def test_timestamp_normalized_to_utc():
    ns = _load_server_ns()
    rec = ns["_event_record"](
        _ev("1-pod", last="2026-12-15T18:00:00+08:00",
            first="2026-12-15T10:00:00Z"), "c")
    assert rec["last_seen"] == "2026-12-15T10:00:00+00:00", rec["last_seen"]
    assert rec["first_seen"] == "2026-12-15T10:00:00+00:00"


# ── 3. 增量写入：阈值 / 状态推进 / 驱逐 ──────────────────────────────────
class _FakeApi:
    def __init__(self, pages):
        self.pages = pages
        self.calls = 0

    def __call__(self, _core, cont):
        self.calls += 1
        return self.pages[self.calls - 1]


def _run_round(ns, pages, written=None):
    ns["_event_page"] = _FakeApi(pages)
    captured = []
    ns["_event_upsert"] = lambda recs: captured.extend(recs)
    ns["_event_sync_once"]()
    return captured


def test_sync_pages_and_threshold_skips_round_two():
    ns = _load_server_ns()
    page1 = ([_ev("1-pod", uid="a", last="2026-12-15T10:00:00Z",
                  first="2026-12-15T09:59:00Z")], "token")
    page2 = ([_ev("2-pod", uid="b", last="2026-12-15T10:00:10Z",
                  first="2026-12-15T09:59:10Z")], "")
    got = _run_round(ns, [page1, page2])
    assert len(got) == 2, got
    assert ns["_event_page"].calls == 2, "continue token 必须继续拉第二页"

    # 第二轮：count 与 last_seen 都没推进 → 全部跳过
    got = _run_round(ns, [page1, page2])
    assert got == [], f"阈值应跳过未变化行，实际写入 {len(got)} 条"

    # 第三轮：count 变化 → 必须写
    page3 = ([_ev("1-pod", uid="a", last="2026-12-15T10:00:20Z",
                  first="2026-12-15T09:59:00Z", count=5)], "")
    got = _run_round(ns, [page3])
    assert [r["event_key"] for r in got] == ["a"], got


def test_sync_evicts_keys_disappeared_from_list():
    ns = _load_server_ns()
    _run_round(ns, [([_ev("1-pod", uid="a", last="2026-12-15T10:00:00Z")], "")])
    _run_round(ns, [([_ev("2-pod", uid="b", last="2026-12-15T10:00:00Z")], "")])
    assert set(ns["_event_written"]) == {"b"}, ns["_event_written"]


def test_sync_write_failure_keeps_state_for_retry():
    ns = _load_server_ns()
    page = ([_ev("1-pod", uid="a", last="2026-12-15T10:00:00Z")], "")

    def boom(_recs):
        raise RuntimeError("db down")

    ns["_event_page"] = _FakeApi([page, page])
    ns["_event_upsert"] = boom
    try:
        ns["_event_sync_once"]()
        raise AssertionError("写失败必须抛出")
    except RuntimeError:
        pass
    assert ns["_event_written"] == {}, "写失败不能推进已写状态"


# ── 4. 分页连接释放 ──────────────────────────────────────────────────────
class _FakeResp:
    def __init__(self, payload):
        self._payload = payload
        self.released = 0

    def read(self):
        return json.dumps(self._payload).encode()

    def release_conn(self):
        self.released += 1


class _FakeEventsApi:
    def __init__(self, payload):
        self.payload = payload
        self.resp = None
        self.kwargs = None

    def list_event_for_all_namespaces(self, **kwargs):
        self.kwargs = kwargs
        self.resp = _FakeResp(self.payload)
        return self.resp


def test_event_page_releases_connection_and_keeps_continue():
    ns = _load_server_ns()
    api = _FakeEventsApi({"items": [{"a": 1}],
                          "metadata": {"continue": "tok"}})
    items, cont = ns["_event_page"](api, "")
    assert items == [{"a": 1}] and cont == "tok"
    assert api.resp.released == 1, "必须 release_conn，否则 50+ 页会耗尽连接池"
    assert api.kwargs["_request_timeout"] == (5, 30)
    assert api.kwargs["field_selector"] == "involvedObject.kind=Pod"


# ── 4b. 故障路径：心跳 / 分页中途失败 / 查询归一化 ──────────────────────
def test_failed_rounds_still_refresh_event_heartbeat():
    """403/网络持续失败不能让心跳停更：否则 watchdog 会形成重启-失败循环。"""
    ns = _load_server_ns()
    ns["_event_heartbeat"] = 0.0
    clock = {"now": 1000.0}

    def fake_sync():
        clock["now"] += 1.0
        raise RuntimeError("403 forbidden")

    ns["_event_sync_once"] = fake_sync
    ns["_k8s_core"] = None
    # 让循环只跑 3 轮：sleep 处抛异常退出
    ns["EVENT_SYNC_INTERVAL"] = 0

    def fake_sleep(_s):
        ns["_sleeps"] = ns.get("_sleeps", 0) + 1
        if ns["_sleeps"] >= 3:
            raise KeyboardInterrupt

    ns["time"] = type("T", (), {"monotonic": staticmethod(lambda: clock["now"]),
                                 "sleep": staticmethod(fake_sleep),
                                 "time": staticmethod(lambda: clock["now"])})
    try:
        ns["_event_sync_loop"]()
    except KeyboardInterrupt:
        pass
    assert ns["_event_heartbeat"] == clock["now"], (
        "进/出双刷：失败轮结束时心跳必须等于最后一轮结束时刻"
    )


def test_event_idle_max_covers_slow_round():
    """一轮 600s deadline + 一个周期 300s 必须小于心跳阈值，否则正常慢轮被误杀。"""
    ns = _load_server_ns()
    assert ns["_EVENT_IDLE_MAX"] >= (
        ns["EVENT_ROUND_TIMEOUT"] + ns["EVENT_SYNC_INTERVAL"]
    ), ns["_EVENT_IDLE_MAX"]


def test_page_failure_discards_whole_round():
    page1 = ([_ev("1-pod", uid="a", last="2026-12-15T10:00:00Z")], "tok")

    class BoomApi:
        def __init__(self):
            self.calls = 0

        def __call__(self, _core, cont):
            self.calls += 1
            if self.calls == 1:
                return page1
            raise RuntimeError("continue 410 gone")

    ns = _load_server_ns()
    ns["_event_page"] = BoomApi()
    written = []
    ns["_event_upsert"] = lambda recs: written.extend(recs)
    ns["_event_written"]["keep-me"] = (1, "2026-12-15T09:00:00+00:00")
    try:
        ns["_event_sync_once"]()
        raise AssertionError("分页失败必须抛出整轮作废")
    except RuntimeError:
        pass
    assert written == [], "分页中途失败不能写半份数据"
    assert "keep-me" in ns["_event_written"], "整轮失败不能驱逐已写状态"


def test_duplicate_fallback_keys_are_merged_before_upsert():
    """无 UID 时回退键可能同轮撞键，ON CONFLICT 会报 affect row a second time。"""
    ns = _load_server_ns()
    same = dict(uid=None, name="1-pod", ns="ci", last="2026-12-15T10:00:00Z")
    ev1 = _ev(**same, count=2)
    ev1["metadata"]["uid"] = ""
    ev2 = _ev(**same, count=5)
    ev2["metadata"]["uid"] = ""
    ev2["lastTimestamp"] = "2026-12-15T10:10:00Z"
    got = _run_round(ns, [([ev1, ev2], "")])
    assert len(got) == 1, f"同键必须先合并，实际 {len(got)} 行"
    assert got[0]["count"] == 5
    assert got[0]["last_seen"] == "2026-12-15T10:10:00+00:00"


def test_pod_events_query_normalizes_timezone():
    from datetime import datetime, timezone
    ns = _load_server_ns()
    calls = []

    class FakeHandler:
        def _ok(self, data, status=200):
            return data

        def _err(self, msg, status=400, list_key="envs"):
            raise AssertionError(f"不应报错: {msg}")

    ns["query_events"] = lambda **kw: calls.append(kw) or []
    h = FakeHandler()
    ns["Handler"]._pod_events(h, {"start_time": ["2026-12-14T18:00:00+08:00"],
                                 "end_time": ["2026-12-15T02:00:00+08:00"]})
    ns["Handler"]._pod_events(h, {"start_time": ["2026-12-14T10:00:00Z"],
                                 "end_time": ["2026-12-14T18:00:00Z"]})
    first, second = calls[0], calls[1]
    assert first["start_time"] == second["start_time"], (first, second)
    assert first["end_time"] == second["end_time"]
    assert first["start_time"].utcoffset().total_seconds() == 0

# ── 5. watchdog ──────────────────────────────────────────────────────────
def test_watchdog_detects_stale_event_thread():
    ns = _load_server_ns()
    now = 10_000.0
    ns["_watcher_heartbeat"] = now
    ns["_capacity_heartbeat"] = now
    ns["_event_heartbeat"] = now - ns["_EVENT_IDLE_MAX"] - 1
    stale = ns["_watchdog_check"](now)
    assert stale and stale[0] == "event", stale


# ── 5b. watchdog 与清理线程的存活路径 ────────────────────────────────────
def test_watchdog_skips_watcher_capacity_in_cp_mode():
    """ER_CROSS_ENRICH_ONLY 没有 watcher/capacity 线程，心跳永不刷新，
    直接查会 400s/720s crash loop；只有 event 线程受 watchdog 管。"""
    ns = _load_server_ns()
    assert ns["ER_CROSS_ENRICH_ONLY"] is False
    ns["ER_CROSS_ENRICH_ONLY"] = True
    now = 10_000.0
    ns["_watcher_heartbeat"] = 0.0      # 早就该判死了
    ns["_capacity_heartbeat"] = 0.0
    ns["_event_heartbeat"] = now        # 健康
    assert ns["_watchdog_check"](now) is None, "CP 模式不能查 watcher/capacity"
    ns["_event_heartbeat"] = now - ns["_EVENT_IDLE_MAX"] - 1
    assert ns["_watchdog_check"](now) == ("event", ns["_EVENT_IDLE_MAX"] + 1)


def test_cleanup_loop_survives_db_connect_failure():
    """DB 瞬断时 connect 抛异常不能杀死清理线程（表只增不减就是从这来的）。"""
    ns = _load_server_ns()
    attempts = {"n": 0}

    class FakePg:
        @staticmethod
        def connect(_dsn):
            attempts["n"] += 1
            raise RuntimeError("db down")

    ns["psycopg2"] = FakePg
    ns["_sleeps"] = 0

    def fake_sleep(_s):
        ns["_sleeps"] += 1
        if ns["_sleeps"] >= 3:
            raise KeyboardInterrupt

    ns["time"] = type("T", (), {"sleep": staticmethod(fake_sleep)})
    try:
        ns["_cleanup_loop"]()
    except KeyboardInterrupt:
        pass
    assert attempts["n"] == 3 and ns["_sleeps"] == 3, (attempts, ns["_sleeps"])


def test_cleanup_skips_round_when_lock_taken():
    """拿不到锁（其它进程在清）必须跳过本轮且不跑清理。"""
    ns = _load_server_ns()
    ran = []

    class FakeCur:
        def __init__(self, outer):
            self.outer = outer

        def execute(self, sql, params=None):
            if "pg_try_advisory_lock" in sql:
                self.outer["got"] = False

        def fetchone(self):
            return (self.outer.get("got", False),)

        def __enter__(self):
            return self

        def __exit__(self, *a):
            return False

    outer = {"got": True}
    conn = type("C", (), {"cursor": lambda self: FakeCur(outer),
                          "commit": lambda self: None,
                          "rollback": lambda self: None,
                          "close": lambda self: None})()
    ns["psycopg2"] = type("P", (), {"connect": staticmethod(lambda _d: conn)})
    ns["_cleanup_old_history"] = lambda: ran.append("history")
    ns["_cleanup_old_events"] = lambda _c: ran.append("events") or 0

    def fake_sleep(_s):
        raise KeyboardInterrupt

    ns["time"] = type("T", (), {"sleep": staticmethod(fake_sleep)})
    try:
        ns["_cleanup_loop"]()
    except KeyboardInterrupt:
        pass
    assert ran == [], "拿不到清理锁必须跳过本轮"


# ── 6. 分批清理 ──────────────────────────────────────────────────────────
class _FakeCur:
    def __init__(self, counts):
        self.counts = list(counts)
        self.sql = []
        self.rowcount = 0

    def execute(self, sql, params=None):
        self.sql.append((sql, params))
        self.rowcount = self.counts.pop(0) if self.counts else 0

    def fetchall(self):
        return []

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False


class _FakeConn:
    def __init__(self, counts):
        self.cur = _FakeCur(counts)

    def cursor(self):
        return self.cur

    def commit(self):
        pass


def test_cleanup_deletes_in_batches():
    ns = _load_server_ns()
    conn = _FakeConn([10000, 10000, 3])
    ns["_get_conn"] = lambda: conn
    ns["_put_conn"] = lambda c, error=False: None
    total = ns["_cleanup_old_events"]("2026-11-15T00:00:00+00:00")
    assert total == 20003, total
    assert len(conn.cur.sql) == 3
    sql, params = conn.cur.sql[0]
    assert "ctid IN" in sql and "LIMIT 10000" in sql
    assert params == ("2026-11-15T00:00:00+00:00",)


# ── 7. 查询 SQL ──────────────────────────────────────────────────────────
def test_query_events_predicates_and_order():
    from datetime import datetime, timezone
    ns = _load_server_ns()
    seen = {}

    class Conn:
        def cursor(self):
            class C:
                def execute(self, sql, params=None):
                    seen["sql"], seen["params"] = sql, params

                def fetchall(self):
                    return (("c", "ns", "1-pod", "u", "Warning", "R",
                             "m", 1, "2026-12-15T10:00:00+00:00",
                             "2026-12-15T10:05:00+00:00"),)

                def __enter__(self):
                    return self

                def __exit__(self, *a):
                    return False

            return C()

        def commit(self):
            pass

    ns["_get_conn"] = Conn
    ns["_put_conn"] = lambda c, error=False: None
    start = datetime(2026, 12, 15, 10, 0, tzinfo=timezone.utc)
    end = datetime(2026, 12, 15, 10, 1, tzinfo=timezone.utc)
    rows = ns["query_events"](start, end, cluster_filter="cn12-001",
                             match_mode="overlap", limit=10, offset=5)
    sql, params = seen["sql"], seen["params"]
    assert "first_seen <= %s" in sql and "last_seen >= %s" in sql
    assert "ORDER BY last_seen DESC, event_key" in sql
    assert "namespace <> ALL(%s)" in sql
    assert params[-2:] == [10, 5]
    assert rows[0]["name"] == "1-pod"


if __name__ == "__main__":
    tests = [v for k, v in sorted(globals().items())
             if k.startswith("test_") and callable(v)]
    for t in tests:
        t()
        print(f"  PASS  {t.__name__}")
    print(f"\n{len(tests)} tests passed ✅")
