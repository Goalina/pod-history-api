"""
remote-history fan-out 聚合端点的测试（不依赖 DB / K8s / 网络）。

运行：
    python3 tests/test_remote_fanout.py
    pytest tests/test_remote_fanout.py

对应设计（2026-12-24 评审）：
- 响应格式与单集群转发一致（count/envs/has_more/limit/offset/total），
  仅每条 env 追加 cluster 字段
- 单集群失败跳过（进 failed 列表 → 响应头），不影响其余集群
- count = 各集群 count 之和；total = 各集群 total 之和；has_more = 任一 true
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
    """构造一个假的上游 resource-api 响应。"""
    n = env_count if env_count is not None else count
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
    _setup({"hk-001": {}, "gy-004": {}},
           {"hk-001": _upstream("hk-001", 3, total=30, has_more=True),
            "gy-004": _upstream("gy-004", 2, total=20)})
    result, failed = _NS["_remote_fanout_history"](QUERY)
    assert result["count"] == 5
    assert result["total"] == 50
    assert result["has_more"] is True
    assert len(result["envs"]) == 5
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
    _setup({"hk-001": {}}, {"hk-001": _upstream("hk-001", 2)})  # 无 total
    result, _ = _NS["_remote_fanout_history"](QUERY)
    assert "total" not in result
    assert result["count"] == 2


def test_fanout_response_shape_matches_upstream():
    """格式一致性：键集合与单集群转发响应一致（cluster 字段除外）。"""
    _setup({"hk-001": {}}, {"hk-001": _upstream("hk-001", 1, total=1)})
    result, _ = _NS["_remote_fanout_history"](QUERY)
    assert set(result.keys()) == {"count", "envs", "has_more", "limit", "offset", "total"}
    env_keys = set(result["envs"][0].keys())
    assert env_keys == {"env_id", "name", "status", "cluster"}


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
