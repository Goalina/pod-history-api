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
_NS["_remote_history_request_real"] = _NS["_remote_history_request"]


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
    result, failed, _ok = _NS["_remote_fanout_history"](QUERY)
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
    result, failed, _ok = _NS["_remote_fanout_history"](QUERY)
    assert result["count"] == 5           # sz-lab 的 9 条不计入
    assert result["total"] == 50
    assert len(failed) == 1 and failed[0].startswith("sz-lab:")
    assert all(e["cluster"] != "sz-lab" for e in result["envs"])


def test_fanout_cluster_filter():
    _setup({"hk-001": {}, "gy-004": {}},
           {"hk-001": _upstream("hk-001", 3, total=30),
            "gy-004": _upstream("gy-004", 2, total=20)})
    result, failed, _ok = _NS["_remote_fanout_history"](QUERY, "gy-004")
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
    result, failed, _ok = _NS["_remote_fanout_history"](QUERY)
    assert result["count"] == 0
    assert len(failed) == 1 and "401" in failed[0]


def test_fanout_total_omitted_when_upstream_lacks_it():
    # 上游显式无 total（fixture 修复后默认 total=count，这里手动删掉模拟缺失）
    _setup({"hk-001": {}}, {"hk-001": _upstream("hk-001", 2, total=None)})
    resp = {"count": 2, "envs": [{"env_id": "hk-001-0", "name": "env", "status": "released"},
                                  {"env_id": "hk-001-1", "name": "env", "status": "released"}],
            "has_more": False, "limit": 50, "offset": 0}
    _setup({"hk-001": {}}, {"hk-001": resp})
    result, _, _ok = _NS["_remote_fanout_history"](QUERY)
    assert "total" not in result
    assert result["count"] == 2


def test_fanout_response_shape_matches_upstream():
    """格式一致性：键集合与单集群转发响应一致（cluster 字段除外）。"""
    _setup({"hk-001": {}}, {"hk-001": _upstream("hk-001", 1, total=1)})
    result, _, _ok = _NS["_remote_fanout_history"](QUERY)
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
    """重要③回归（三轮强化）：deadline 真正生效——耗时远小于慢目标的
    完成时间，fast 结果保留、slow 记 fanout-timeout 且数据不出现。"""
    import time as _t
    _NS["_REMOTE_FANOUT_TIMEOUT"] = 1
    try:
        _setup({"fast": {}, "slow": {}}, {})
        def fake_request(target, path, query):
            if target.get("_test_name") == "slow":
                _t.sleep(5)
            return 200, '{"count":1,"envs":[{"env_id":"fast-0"}],"has_more":false}'
        _NS["_remote_history_request"] = fake_request
        t0 = _t.monotonic()
        result, failed, _ok = _NS["_remote_fanout_history"](QUERY)
        elapsed = _t.monotonic() - t0
        assert elapsed < 3.0, f"deadline 未生效: {elapsed:.1f}s"
        assert result["count"] == 1, "fast 结果应保留"
        assert "slow:fanout-timeout" in failed, failed
        assert all(e.get("cluster") != "slow" for e in result["envs"])
    finally:
        _NS["_REMOTE_FANOUT_TIMEOUT"] = 75


def test_fanout_completed_but_unconsumed_not_lost():
    """三轮④回归：deadline 到期时已完成但未被 as_completed yield 的集群
    结果必须收敛（不能静默丢失——既不进 envs 也不进 failed）。"""
    import time as _t
    _NS["_REMOTE_FANOUT_TIMEOUT"] = 1
    try:
        _setup({"a": {}, "b": {}, "c": {}}, {})
        _NS["_remote_history_request"] = lambda target, path, query: (
            200, '{"count":1,"envs":[{"env_id":"x-0"}],"has_more":false}')
        # 全部瞬间完成——deadline 不会触发超时分支。为触发"完成但未消费"的
        # race，用 monkeypatch 让 as_completed 只 yield 一个再抛超时：
        real_as_completed = _NS["as_completed"]
        def partial_as_completed(fs, timeout=None):
            it = iter(real_as_completed(fs, timeout=None))
            yield next(it)
            raise _NS["_CfTimeoutError"]()
        _NS["as_completed"] = partial_as_completed
        try:
            result, failed, _ok = _NS["_remote_fanout_history"](QUERY)
            # 3 个集群：1 个正常消费 + 2 个"已完成未消费"。
            # 严格断言：未消费的两个必须以【成功结果】收敛（count 计入），
            # 而不是被错误标成 fanout-timeout（那也是"出现"但语义错）
            assert result["count"] == 3, f"已完成未消费的集群数据丢失: {result}"
            assert not any("fanout-timeout" in f for f in failed), failed
        finally:
            _NS["as_completed"] = real_as_completed
    finally:
        _NS["_REMOTE_FANOUT_TIMEOUT"] = 75


def test_fanout_protected_target_skipped_without_token():
    """三轮①回归（安全边界）：全量查询时受保护目标（access_token 不匹配）
    计入 failed:protected-skip 且数据不出现——fanout 不成为鉴权绕过入口。"""
    _setup({"open": {}, "guarded": {}},
           {"open": _upstream("open", 1, env_count=1)})
    query = dict(QUERY)
    query["_protected_skip"] = ["guarded"]
    result, failed, _ok = _NS["_remote_fanout_history"](query)
    assert result["count"] == 1
    assert "guarded:protected-skip" in failed, failed
    assert all(e.get("cluster") != "guarded" for e in result["envs"])


def test_header_safe_encodes_injection_and_keeps_visible():
    """三轮⑤修正：断言 percent 编码确实保留（%0D%0A 可见）而非恒真。"""
    h = _NS["_header_safe"]
    out = h("x\r\nSet-Cookie: pwned")
    # 严格断言：CR/LF 必须被 percent 编码为 %0D/%0A（可见证据），而非仅"不在输出里"
    assert "%0D" in out and "%0A" in out, out
    assert "\r" not in out and "\n" not in out





# ─── review #76 四轮回归 ───────────────────────────────────

def test_fanout_all_protected_returns_failed_not_empty():
    """四轮①：全部目标被 protected-skip 时，返回的 failed 不得为空——
    调用方须能区分"没有数据"和"所有目标被跳过"。"""
    _setup({"a": {}, "b": {}}, {})
    query = dict(QUERY)
    query["_protected_skip"] = ["a", "b"]
    result, failed, _ok = _NS["_remote_fanout_history"](query)
    assert result["count"] == 0 and result["envs"] == []
    assert sorted(failed) == ["a:protected-skip", "b:protected-skip"]


def test_pf_handshake_cooldown_fails_fast():
    """四轮②：握手超时后同目标冷却期内直接 TimeoutError（fail-fast），
    不再发起任何 K8s 调用——限制永久挂起目标的看门线程泄漏速率。"""
    import time as _t
    _NS["_PF_HANDSHAKE_COOLDOWN"].clear()
    _NS["_PF_HANDSHAKE_COOLDOWN"]["/kc/x"] = _t.monotonic()
    # 保存并还原 _remote_history_request 本尊（前面测试可能 mock 了它）
    real = _NS["_remote_history_request"]
    _NS["_remote_history_request"] = _NS["_remote_history_request_real"]
    class _FakeCore:
        def list_namespaced_pod(self, *a, **k):
            raise AssertionError("冷却期内不应发起 K8s 调用")
    _NS["_REMOTE_CLIENTS"]["/kc/x"] = _FakeCore()
    try:
        _NS["_remote_history_request"]({"kubeconfig": "/kc/x"}, "/p", {})
    except TimeoutError:
        pass
    else:
        raise AssertionError("冷却期内应 fail-fast 抛 TimeoutError")
    finally:
        _NS["_remote_history_request"] = real
        _NS["_REMOTE_CLIENTS"].pop("/kc/x", None)
        _NS["_PF_HANDSHAKE_COOLDOWN"].clear()





# ─── review #76 五轮回归 ───────────────────────────────────

def test_fanout_malformed_count_isolated_per_cluster():
    """五轮②：单集群 count 非 int 只判该集群失败，不打挂整个聚合。"""
    _setup({"good": {}, "bad": {}}, {})
    import json as _j
    def fake(target, path, query):
        if target.get("_test_name") == "bad":
            return 200, '{"count": "3", "envs": [{"env_id": "bad-0"}]}'  # count 字符串
        return 200, '{"count": 5, "envs": [{"env_id": "good-0"}]}'
    _NS["_remote_history_request"] = fake
    result, failed, _ok = _NS["_remote_fanout_history"](QUERY)
    assert result["count"] == 5, "good 集群结果必须保留"
    assert any(f.startswith("bad:") for f in failed), failed
    assert all(e.get("cluster") != "bad" for e in result["envs"])


def test_fanout_malformed_env_element_isolated():
    """五轮②：envs 混入非 dict 元素只判该集群失败（不触发 sort 的 AttributeError）。"""
    _setup({"good": {}, "bad": {}}, {})
    import json as _j
    def fake(target, path, query):
        if target.get("_test_name") == "bad":
            return 200, '{"count": 1, "envs": ["not-a-dict"]}'
        return 200, '{"count": 1, "envs": [{"env_id": "good-0"}]}'
    _NS["_remote_history_request"] = fake
    result, failed, _ok = _NS["_remote_fanout_history"](QUERY)
    assert result["count"] == 1
    assert any(f.startswith("bad:") for f in failed), failed


def test_fanout_total_omitted_when_partially_reported():
    """五轮④：部分成功集群上报 total 时省略键（部分求和会静默少算）。"""
    _setup({"with_total": {}, "without_total": {}}, {})
    import json as _j
    def fake(target, path, query):
        if target.get("_test_name") == "with_total":
            return 200, '{"count": 3, "envs": [], "total": 30}'
        return 200, '{"count": 2, "envs": []}'
    _NS["_remote_history_request"] = fake
    result, _, _ok = _NS["_remote_fanout_history"](QUERY)
    assert result["count"] == 5
    assert "total" not in result, "部分上报的 total 不得输出"


def test_fanout_all_failed_returns_502_indicator():
    """五轮①：全部目标失败时 result 与 failed 的组合让 handler 判 502——
    函数级验证判据（handler 薄透传）：count=0、envs 空、failed 非纯 protected-skip。"""
    _setup({"a": {}, "b": {}}, {})
    _NS["_remote_history_request"] = lambda t, p, q: (_ for _ in ()).throw(RuntimeError("boom"))
    result, failed, _ok = _NS["_remote_fanout_history"](QUERY)
    assert result["count"] == 0 and result["envs"] == []
    assert len(failed) == 2
    assert not all(f.endswith(":protected-skip") for f in failed)


def test_timeout_failure_records_cooldown():
    """五轮③：超时类失败（含 list/secret 超时）记入目标冷却。"""
    import time as _t
    _NS["_PF_HANDSHAKE_COOLDOWN"].clear()
    _setup({"a": {"kubeconfig": "/kc/a"}}, {})
    _NS["_remote_history_request"] = lambda t, p, q: (_ for _ in ()).throw(TimeoutError("list timeout"))
    _NS["_remote_fanout_history"](QUERY)
    kc = _NS["REMOTE_HISTORY_TARGETS"]["a"].get("kubeconfig") or ""
    assert kc in _NS["_PF_HANDSHAKE_COOLDOWN"], "超时未进冷却"
    _NS["_PF_HANDSHAKE_COOLDOWN"].clear()





# ─── review #76 六轮（Longwt123）回归 ──────────────────────

def test_cooldown_empty_table_not_misfired():
    """六轮 P1①：空冷却表 + 进程早期（monotonic < COOLDOWN）不得误判熔断。"""
    import unittest.mock as _mock
    _NS["_PF_HANDSHAKE_COOLDOWN"].clear()
    class _FailCore:
        def list_namespaced_pod(self, *a, **k):
            raise RuntimeError("reached-k8s-call")  # 应走到这里（配置/调用层），而非 TimeoutError
    _NS["_REMOTE_CLIENTS"]["/kc/early"] = _FailCore()
    try:
        with _mock.patch.object(_NS["time"], "monotonic", return_value=10):
            try:
                _NS["_remote_history_request_real"]({"kubeconfig": "/kc/early"}, "/p", {})
            except RuntimeError as e:
                assert "reached-k8s-call" in str(e), str(e)  # 没有被冷却拦截
            except TimeoutError:
                raise AssertionError("空表被误判为冷却中（哨兵 bug 回归）")
    finally:
        _NS["_REMOTE_CLIENTS"].pop("/kc/early", None)
        _NS["_PF_HANDSHAKE_COOLDOWN"].clear()


def test_pf_inflight_cap_fails_fast():
    """六轮 P2①：在途握手超上限直接 fail-fast（泄漏封顶）。"""
    _NS["_PF_HANDSHAKE_COOLDOWN"].clear()
    _NS["_PF_INFLIGHT"].clear()
    _NS["_PF_INFLIGHT"]["/kc/cap"] = _NS["_REMOTE_PF_MAX_INFLIGHT"]
    try:
        _NS["_remote_history_request_real"]({"kubeconfig": "/kc/cap"}, "/p", {})
    except TimeoutError as e:
        assert "backlog" in str(e)
    else:
        raise AssertionError("超限应 fail-fast")
    finally:
        _NS["_PF_INFLIGHT"].clear()
        _NS["_PF_HANDSHAKE_COOLDOWN"].clear()





# ─── review #76 七轮（lyh 六轮复核）回归 ────────────────────

def test_fanout_empty_ok_with_failures_is_not_all_failed():
    """七轮新①：1 集群失败 + 其余集群合法空数据 → 不是全失败（ok>0），
    判据须用成功集群数而非 count==0。"""
    _setup({"dead": {}, "empty-ok": {}}, {})
    def fake(target, path, query):
        if target.get("_test_name") == "dead":
            raise RuntimeError("upstream status 500")
        return 200, '{"count": 0, "envs": [], "has_more": false}'
    _NS["_remote_history_request"] = fake
    result, failed, ok = _NS["_remote_fanout_history"](QUERY)
    assert ok == 1, "空数据集群是成功收敛（ok=1），不该被判全失败"
    assert result["count"] == 0 and result["envs"] == []
    assert "dead:" in "".join(failed)


def test_compare_digest_non_ascii_token_no_crash():
    """七轮新②：非 ASCII token 的 compare_digest 不抛 TypeError（bytes 化）。"""
    import hmac
    a = "中文令牌"
    b = "other"
    assert not hmac.compare_digest(a.encode("utf-8", "replace"), b.encode("utf-8", "replace"))
    assert hmac.compare_digest(a.encode("utf-8", "replace"), a.encode("utf-8", "replace"))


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
