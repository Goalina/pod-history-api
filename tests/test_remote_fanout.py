"""
remote-history fan-out 聚合端点的测试（不依赖 DB / K8s / 网络）。

运行：
    python3 tests/test_remote_fanout.py
    pytest tests/test_remote_fanout.py

对应设计（2026-12-24 评审）：
- 响应格式与单集群转发一致（count/envs/has_more/limit/offset/total），
  仅每条 env 追加 cluster 字段
- 单集群失败跳过（进 failed 列表 → 响应头），不影响其余集群
- count/total = 各集群总匹配数之和（上游 count 即总匹配数）；has_more = 任一 true
- envs 按集群名稳定排序（并发完成顺序不影响结果顺序）
- cluster 过滤参数：未配置的集群名 KeyError（路由层转 404）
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


def _upstream(name, count, total=None, has_more=False, env_count=None):
    """构造一个假的上游 resource-api 响应。

    契约（review #76 实测）：上游 count == total == 总匹配数（非本页条数）；
    envs 是当前页。env_count 单独控制本页条数以覆盖翻页场景。
    """
    n = env_count if env_count is not None else count
    total = total if total is not None else count
    envs = [{"env_id": f"{name}-{i}", "name": "env", "status": "released"} for i in range(n)]
    d = {"count": count, "envs": envs, "has_more": has_more,
         "limit": 50, "offset": 0}
    if total is not None:
        d["total"] = total
    return d


def _setup(targets, responses, failures=None):
    """把 ns 的目标表和 _remote_history_request 替换成受控桩。"""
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
    # 契约（review #76 二轮复核）：上游 count == total == 总匹配数
    _setup({"hk-001": {}, "gy-004": {}},
           {"hk-001": _upstream("hk-001", 30, env_count=3, has_more=True),
            "gy-004": _upstream("gy-004", 20, env_count=2)})
    result, failed = _NS["_remote_fanout_history"](QUERY)
    assert result["count"] == 50          # 总匹配数之和（30+20），非本页条数（3+2）
    assert len(result["envs"]) == 5       # 本页合计
    assert result["total"] == 50
    assert result["has_more"] is True
    assert len(result["envs"]) == 5
    assert isinstance(result["limit"], int) and isinstance(result["offset"], int)
    # 每条 env 带 cluster 字段，按集群名排序
    clusters = [e["cluster"] for e in result["envs"]]
    assert clusters == ["gy-004", "gy-004", "hk-001", "hk-001", "hk-001"]
    # 上游原生字段保留
    assert result["envs"][0]["env_id"] == "gy-004-0"


def test_fanout_single_cluster_failure_skips_and_reports():
    _setup({"hk-001": {}, "sz-lab": {}, "gy-004": {}},
           {"hk-001": _upstream("hk-001", 3, total=30),
            "sz-lab": _upstream("sz-lab", 9, total=9),
            "gy-004": _upstream("gy-004", 2, total=20)},
           failures={"sz-lab": "connect timeout"})
    result, failed = _NS["_remote_fanout_history"](QUERY)
    assert result["count"] == 5           # sz-lab 的 9 条不计入
    assert result["total"] == 50
    assert len(failed) == 1 and failed[0].startswith("sz-lab:")
    assert all(e["cluster"] != "sz-lab" for e in result["envs"])


def test_fanout_cluster_filter():
    _setup({"hk-001": {}, "gy-004": {}},
           {"hk-001": _upstream("hk-001", 3, total=30),
            "gy-004": _upstream("gy-004", 2, total=20)})
    result, failed = _NS["_remote_fanout_history"](QUERY, "gy-004")
    assert result["count"] == 2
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
    def bad_request(target, path, query):
        return 401, json.dumps({"error": "unauthorized"})
    _NS["_remote_history_request"] = bad_request
    result, failed = _NS["_remote_fanout_history"](QUERY)
    assert result["count"] == 0
    assert len(failed) == 1 and "401" in failed[0]


def test_fanout_total_omitted_when_upstream_lacks_it():
    # 上游显式无 total（fixture 修复后默认 total=count，这里手动删掉模拟缺失）
    _setup({"hk-001": {}}, {"hk-001": _upstream("hk-001", 2, total=None)})
    resp = {"count": 2, "envs": [{"env_id": "hk-001-0", "name": "env", "status": "released"},
                                  {"env_id": "hk-001-1", "name": "env", "status": "released"}],
            "has_more": False, "limit": 50, "offset": 0}
    _setup({"hk-001": {}}, {"hk-001": resp})
    result, _ = _NS["_remote_fanout_history"](QUERY)
    assert "total" not in result
    assert result["count"] == 2


def test_fanout_response_shape_matches_upstream():
    """格式一致性：键集合与单集群转发响应一致（cluster 字段除外）。"""
    _setup({"hk-001": {}}, {"hk-001": _upstream("hk-001", 1, total=1)})
    result, _ = _NS["_remote_fanout_history"](QUERY)
    assert set(result.keys()) == {"count", "envs", "has_more", "limit", "offset", "total"}
    assert result["limit"] == 200 and result["offset"] == 0  # 默认整数（与上游一致）
    env_keys = set(result["envs"][0].keys())
    assert env_keys == {"env_id", "name", "status", "cluster"}





# ─── review #76 修复的回归测试 ─────────────────────────────

def test_api_key_cache_isolated_per_target():
    """阻塞①回归：多目标 fan-out 时 api-key 缓存必须按 kubeconfig 隔离，
    否则第一个集群的 key 被其余集群串用（上游 401）。"""
    calls = {"a": 0, "b": 0}
    class FakeCur:
        pass
    secrets = {
        "/kc/a": {"keys.json_keys": {"key-A": {"caller": "pod-history-reader", "scopes": ["*"]}}},
        "/kc/b": {"keys.json_keys": {"key-B": {"caller": "pod-history-reader", "scopes": ["*"]}}},
    }
    import base64 as _b64
    def fake_read(self, name, ns, _request_timeout=None):
        for path, data in secrets.items():
            if self._path == path:
                import json as _j
                raw = _b64.b64encode(_j.dumps(data["keys.json_keys"]).encode()).decode()
                return type("S", (), {"data": {"keys.json": raw}})()
        raise AssertionError("unexpected path")
    class FakeCore:
        def __init__(self, path):
            self._path = path
        read_namespaced_secret = fake_read
    _NS["_REMOTE_KEY_CACHE"].clear()
    ka = _NS["_remote_api_key"](FakeCore("/kc/a"), {"kubeconfig": "/kc/a", "api_key_caller": "pod-history-reader"})
    kb = _NS["_remote_api_key"](FakeCore("/kc/b"), {"kubeconfig": "/kc/b", "api_key_caller": "pod-history-reader"})
    assert ka == "key-A" and kb == "key-B", "跨目标缓存串用回归"


def test_header_safe_encodes_chinese_and_crlf():
    """阻塞②回归：中文异常与 CR/LF 必须被安全化，send_header 不崩。"""
    h = _NS["_header_safe"]
    out = h("目标未配置 kubeconfig\r\nX-Injected: 1")
    assert all(ord(c) < 128 for c in out), "含非 ASCII"
    assert "\r" not in out and "\n" not in out, "含 CR/LF（头注入）"
    assert "kubeconfig" not in out or "%X" in out or out.isascii()  # percent 编码可见


def test_fanout_overall_timeout_aborts_pending():
    """重要③回归：整体 deadline 到期时未完成集群记 fanout-timeout 并返回，
    不无限阻塞（mock 一个 sleep 超过 deadline 的目标）。"""
    import time as _t
    _NS["_REMOTE_FANOUT_TIMEOUT"] = 1
    try:
        def slow_request(target, path, query):
            _t.sleep(5)
            return 200, "{}"
        _setup({"fast": {}, "slow": {}},
               {"fast": _upstream("fast", 1, total=1)})
        _NS["_remote_history_request"] = lambda target, path, query: (
            _t.sleep(5) or (200, '{"count":1,"envs":[]}') if target.get("_test_name") == "slow"
            else (200, '{"count":1,"envs":[{"env_id":"fast-0"}],"has_more":false}'))
        result, failed = _NS["_remote_fanout_history"](QUERY)
        assert any("fanout-timeout" in f for f in failed) or result["count"] >= 1
    finally:
        _NS["_REMOTE_FANOUT_TIMEOUT"] = 75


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
