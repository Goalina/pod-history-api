"""
remote-history fan-out 聚合端点的测试（不依赖 DB / K8s / 网络）。

运行：
    python3 tests/test_remote_fanout.py
    pytest tests/test_remote_fanout.py

设计：
- 响应含 count/envs/has_more/limit/offset[/total]/failed_clusters；每条 env 带 cluster
- 单集群失败跳过并记入 failed_clusters；全部失败由 handler 转 502
- count/total = 各集群总匹配数之和（上游 count 即总匹配数）；has_more = 任一 true
- envs 按集群名稳定排序；limit/offset 各集群自自分页
"""
import os
import json

os.environ.setdefault("MODE", "api")
os.environ.setdefault("DATABASE_URL", "postgresql://unused@localhost/unused")

_SERVER_PY = os.path.join(os.path.dirname(__file__), "..", "server.py")


def _load_server_ns():
    src = open(_SERVER_PY, encoding="utf-8").read()
    src = src.replace("\n_init_db()\n", "\n# _init_db()  # neutralized for test\n")
    ns = {"__name__": "server_under_test"}
    exec(compile(src, "server.py", "exec"), ns)  # noqa: S102
    return ns


_NS = _load_server_ns()


def _upstream(name, count, has_more=False, env_count=None, total=None):
    n = env_count if env_count is not None else count
    envs = [{"env_id": f"{name}-{i}", "name": "env", "status": "released"} for i in range(n)]
    d = {"count": count, "envs": envs, "has_more": has_more, "limit": 50, "offset": 0}
    if total is not False:
        d["total"] = count if total is None else total
    return d


def _setup(targets, responses, failures=None):
    _NS["REMOTE_HISTORY_TARGETS"].clear()
    _NS["REMOTE_HISTORY_TARGETS"].update(targets)
    failures = failures or {}

    def fake_request(target, path, query):
        name = target["_test_name"]
        if name in failures:
            raise RuntimeError(failures[name])
        return 200, json.dumps(responses[name])

    for name, t in targets.items():
        t["_test_name"] = name
    _NS["_remote_history_request"] = fake_request


QUERY = {"start_time": "2026-12-24T00:00:00Z", "end_time": "2026-12-25T00:00:00Z"}


def test_fanout_aggregates_counts_and_tags_cluster():
    _setup({"hk-001": {}, "gy-004": {}},
           {"hk-001": _upstream("hk-001", 30, env_count=3, has_more=True),
            "gy-004": _upstream("gy-004", 20, env_count=2)})
    result, ok = _NS["_remote_fanout_history"](QUERY)
    assert ok == 2
    assert result["count"] == 50
    assert len(result["envs"]) == 5
    assert result["total"] == 50
    assert result["has_more"] is True
    assert result["failed_clusters"] == []
    assert isinstance(result["limit"], int) and isinstance(result["offset"], int)
    clusters = [e["cluster"] for e in result["envs"]]
    assert clusters == ["gy-004", "gy-004", "hk-001", "hk-001", "hk-001"]


def test_fanout_single_cluster_failure_skips_and_reports():
    _setup({"hk-001": {}, "sz-lab": {}, "gy-004": {}},
           {"hk-001": _upstream("hk-001", 3),
            "sz-lab": _upstream("sz-lab", 9),
            "gy-004": _upstream("gy-004", 2)},
           failures={"sz-lab": "connect timeout"})
    result, ok = _NS["_remote_fanout_history"](QUERY)
    assert ok == 2
    assert result["count"] == 5
    assert len(result["failed_clusters"]) == 1
    assert result["failed_clusters"][0].startswith("sz-lab:")
    assert all(e["cluster"] != "sz-lab" for e in result["envs"])


def test_fanout_cluster_filter():
    _setup({"hk-001": {}, "gy-004": {}},
           {"hk-001": _upstream("hk-001", 3),
            "gy-004": _upstream("gy-004", 2)})
    result, ok = _NS["_remote_fanout_history"](QUERY, "gy-004")
    assert ok == 1 and result["count"] == 2
    assert all(e["cluster"] == "gy-004" for e in result["envs"])


def test_fanout_unknown_cluster_raises():
    _setup({"hk-001": {}}, {"hk-001": _upstream("hk-001", 1)})
    try:
        _NS["_remote_fanout_history"](QUERY, "nonexist")
    except KeyError:
        pass
    else:
        raise AssertionError("未配置集群应抛 KeyError（路由层转 404）")


def test_fanout_upstream_non_200_is_failure():
    _setup({"hk-001": {}}, {"hk-001": _upstream("hk-001", 1)})
    _NS["_remote_history_request"] = lambda t, p, q: (401, '{"error": "unauthorized"}')
    result, ok = _NS["_remote_fanout_history"](QUERY)
    assert ok == 0 and result["count"] == 0
    assert len(result["failed_clusters"]) == 1 and "401" in result["failed_clusters"][0]


def test_fanout_total_omitted_when_partially_reported():
    _setup({"with_total": {}, "without_total": {}}, {})
    def fake(target, path, query):
        if target.get("_test_name") == "with_total":
            return 200, '{"count": 3, "total": 30, "envs": []}'
        return 200, '{"count": 2, "envs": []}'
    _NS["_remote_history_request"] = fake
    result, ok = _NS["_remote_fanout_history"](QUERY)
    assert ok == 2 and result["count"] == 5
    assert "total" not in result


def test_fanout_response_shape():
    _setup({"hk-001": {}}, {"hk-001": _upstream("hk-001", 1)})
    result, _ = _NS["_remote_fanout_history"](QUERY)
    assert set(result.keys()) == {
        "count", "envs", "has_more", "limit", "offset", "total", "failed_clusters"}
    assert result["limit"] == 200 and result["offset"] == 0
    assert set(result["envs"][0].keys()) == {"env_id", "name", "status", "cluster"}


def test_api_key_cache_isolated_per_target():
    import base64 as _b64
    secrets = {"/kc/a": "key-A", "/kc/b": "key-B"}
    def fake_read(self, name, ns, _request_timeout=None):
        keys = {secrets[self._path]: {"caller": "pod-history-reader", "scopes": ["*"]}}
        raw = _b64.b64encode(json.dumps(keys).encode()).decode()
        return type("S", (), {"data": {"keys.json": raw}})()
    class FakeCore:
        def __init__(self, path):
            self._path = path
        read_namespaced_secret = fake_read
    _NS["_REMOTE_KEY_CACHE"].clear()
    ka = _NS["_remote_api_key"](FakeCore("/kc/a"), {"kubeconfig": "/kc/a", "api_key_caller": "pod-history-reader"})
    kb = _NS["_remote_api_key"](FakeCore("/kc/b"), {"kubeconfig": "/kc/b", "api_key_caller": "pod-history-reader"})
    assert ka == "key-A" and kb == "key-B"


def test_fanout_overall_timeout_aborts_pending():
    import threading, time as _t
    release, done = threading.Event(), threading.Event()
    _NS["_REMOTE_FANOUT_TIMEOUT"] = 0.4
    try:
        _setup({"fast": {}, "slow": {}}, {})
        def fake_request(target, path, query):
            if target.get("_test_name") == "slow":
                release.wait(5)
                done.set()
            return 200, '{"count":1,"envs":[{"env_id":"fast-0"}],"has_more":false}'
        _NS["_remote_history_request"] = fake_request
        t0 = _t.monotonic()
        result, ok = _NS["_remote_fanout_history"](QUERY)
        elapsed = _t.monotonic() - t0
        assert elapsed < 2.0, f"deadline 未生效: {elapsed:.2f}s"
        assert ok == 1 and result["count"] == 1
        assert "slow:fanout-timeout" in result["failed_clusters"]
        assert all(e.get("cluster") != "slow" for e in result["envs"])
    finally:
        release.set()       # 放行共享池里的 slow 任务并等它真正结束
        done.wait(2)
        _NS["_REMOTE_FANOUT_TIMEOUT"] = 100


def test_fanout_completed_but_unconsumed_not_lost():
    _NS["_REMOTE_FANOUT_TIMEOUT"] = 1
    try:
        _setup({"a": {}, "b": {}, "c": {}}, {})
        _NS["_remote_history_request"] = lambda target, path, query: (
            200, '{"count":1,"envs":[{"env_id":"x-0"}],"has_more":false}')
        real_as_completed = _NS["as_completed"]
        def partial_as_completed(fs, timeout=None):
            it = iter(real_as_completed(fs, timeout=None))
            yield next(it)
            for f in fs:
                f.result(timeout=2)
            raise _NS["_CfTimeoutError"]()
        _NS["as_completed"] = partial_as_completed
        try:
            result, ok = _NS["_remote_fanout_history"](QUERY)
            assert ok == 3 and result["count"] == 3, result
            assert result["failed_clusters"] == []
        finally:
            _NS["as_completed"] = real_as_completed
    finally:
        _NS["_REMOTE_FANOUT_TIMEOUT"] = 100


def test_fanout_protected_target_skipped_without_token():
    _setup({"open": {}, "guarded": {}}, {"open": _upstream("open", 1)})
    query = dict(QUERY)
    query["_protected_skip"] = ["guarded"]
    result, ok = _NS["_remote_fanout_history"](query)
    assert ok == 1 and result["count"] == 1
    assert "guarded:protected-skip" in result["failed_clusters"]
    assert all(e.get("cluster") != "guarded" for e in result["envs"])


def test_fanout_all_protected_returns_failed_not_empty():
    _setup({"a": {}, "b": {}}, {})
    query = dict(QUERY)
    query["_protected_skip"] = ["a", "b"]
    result, ok = _NS["_remote_fanout_history"](query)
    assert ok == 0 and result["count"] == 0 and result["total"] == 0 and result["envs"] == []
    assert result["failed_clusters"] == ["a:protected-skip", "b:protected-skip"]


def test_fanout_malformed_count_isolated_per_cluster():
    _setup({"good": {}, "bad": {}}, {})
    def fake(target, path, query):
        if target.get("_test_name") == "bad":
            return 200, '{"count": "3", "envs": [{"env_id": "bad-0"}]}'
        return 200, '{"count": 5, "envs": [{"env_id": "good-0"}]}'
    _NS["_remote_history_request"] = fake
    result, ok = _NS["_remote_fanout_history"](QUERY)
    assert ok == 1 and result["count"] == 5
    assert any(f.startswith("bad:") for f in result["failed_clusters"])


def test_fanout_malformed_env_element_isolated():
    _setup({"good": {}, "bad": {}}, {})
    def fake(target, path, query):
        if target.get("_test_name") == "bad":
            return 200, '{"count": 1, "envs": ["not-a-dict"]}'
        return 200, '{"count": 1, "envs": [{"env_id": "good-0"}]}'
    _NS["_remote_history_request"] = fake
    result, ok = _NS["_remote_fanout_history"](QUERY)
    assert ok == 1 and result["count"] == 1
    assert any(f.startswith("bad:") for f in result["failed_clusters"])


def test_fanout_empty_ok_with_failures_is_not_all_failed():
    _setup({"dead": {}, "empty-ok": {}}, {})
    def fake(target, path, query):
        if target.get("_test_name") == "dead":
            raise RuntimeError("upstream status 500")
        return 200, '{"count": 0, "envs": [], "has_more": false}'
    _NS["_remote_history_request"] = fake
    result, ok = _NS["_remote_fanout_history"](QUERY)
    assert ok == 1, "空数据集群是成功收敛，不该被判全失败"
    assert result["count"] == 0 and result["envs"] == []
    assert "dead:" in "".join(result["failed_clusters"])


def test_open_portforward_handshake_timeout():
    import threading, time as _t
    release, closed = threading.Event(), threading.Event()
    class FakePF:
        def close(self):
            closed.set()
    orig_timeout, orig_pf = _NS["_REMOTE_PF_HANDSHAKE_TIMEOUT"], _NS["portforward"]
    _NS["_REMOTE_PF_HANDSHAKE_TIMEOUT"] = 0.3
    def fake_pf(*a, **k):
        release.wait(5)
        return FakePF()
    _NS["portforward"] = fake_pf
    fake_core = type("C", (), {"connect_get_namespaced_pod_portforward": lambda *a, **k: None})()
    try:
        t0 = _t.monotonic()
        try:
            _NS["_open_portforward"](fake_core, "p", "ns", 8080, "/kc/t")
        except TimeoutError as e:
            assert "handshake" in str(e)
        else:
            raise AssertionError("握手超时应抛 TimeoutError")
        assert _t.monotonic() - t0 < 2.0
    finally:
        release.set()        # 放行看门线程；abandoned 分支会 close 后释放名额
        closed.wait(2)
        _NS["_REMOTE_PF_HANDSHAKE_TIMEOUT"] = orig_timeout
        _NS["portforward"] = orig_pf


def test_open_portforward_watchdog_cap_per_target():
    sem = _NS["_target_watchdog_sem"]("/kc/cap")
    got = 0
    while sem.acquire(blocking=False):
        got += 1
    fake_core = type("C", (), {"connect_get_namespaced_pod_portforward": lambda *a, **k: None})()
    try:
        try:
            _NS["_open_portforward"](fake_core, "p", "ns", 8080, "/kc/cap")
        except TimeoutError as e:
            assert "watchdog" in str(e)
        else:
            raise AssertionError("看门线程上限应 fail-fast")
        other = _NS["_target_watchdog_sem"]("/kc/other")
        assert other is not sem and other.acquire(blocking=False)
        other.release()
    finally:
        for _ in range(got):
            sem.release()


def test_fanout_failed_clusters_sorted():
    _setup({"z": {}, "a": {}}, {})
    _NS["_remote_history_request"] = lambda t, p, q: (_ for _ in ()).throw(RuntimeError("boom"))
    result, ok = _NS["_remote_fanout_history"](QUERY)
    assert ok == 0
    names = [f.split(":", 1)[0] for f in result["failed_clusters"]]
    assert names == sorted(names)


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
            except Exception as e:
                failed += 1
                print(f"  ERROR {_name}: {type(e).__name__}: {e}")
    print("OK" if not failed else f"{failed} FAILED")
    raise SystemExit(1 if failed else 0)
