# 纯 AtomGit 集群 404 噪音修复（#9：ER 同步前置 CRD 探测）的单元测试。
#
# 与 test_binding_sync.py 同一做法：exec server.py 到独立命名空间（注释掉
# 模块级 _init_db），Fake 客户端模拟发现接口的三种响应。
#
# 运行：
#     python3 tests/test_er_api_probe.py
#     pytest tests/test_er_api_probe.py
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


from kubernetes import client as k8s_client


class FakeApiClient:
    def __init__(self, statuses):
        self.statuses = list(statuses)  # 依次抛出的 ApiException 状态码
        self.probe_count = 0

    def call_api(self, *args, **kwargs):
        self.probe_count += 1
        if self.statuses:
            status = self.statuses.pop(0)
            raise k8s_client.ApiException(status=status, reason="probe")
        return ({}, 200, {})


class FakeCustom:
    def __init__(self, statuses):
        self.api_client = FakeApiClient(statuses)

    def list_cluster_custom_object(self, **kwargs):
        raise RuntimeError("不应到达 list（应被前置探测挡掉）")


def test_er_api_probe_404_cached():
    # 纯 AtomGit 集群：发现接口 404 → 跳过 ER 同步；负结果缓存（不再探测）
    ns = _load_server_ns()
    ns["_k8s_custom"] = FakeCustom([404])
    assert ns["_er_api_present"]() is False
    assert ns["_k8s_custom"].api_client.probe_count == 1
    # 第二次直接走缓存，不再发探测请求
    assert ns["_er_api_present"]() is False
    assert ns["_k8s_custom"].api_client.probe_count == 1
    # _sync_ephemeral_runners 前置返回，不触碰 list
    ns["_sync_ephemeral_runners"]()
    print("PASS: 404 → 跳过 ER 同步且负缓存")


def test_er_api_probe_ok_and_403():
    # ARC 集群：发现接口 200 → 存在（不缓存，后续周期仍探测，后装 CRD 可生效）
    ns = _load_server_ns()
    ns["_k8s_custom"] = FakeCustom([])
    assert ns["_er_api_present"]() is True
    assert ns["_k8s_custom"].api_client.probe_count == 1
    assert ns["_er_api_present"]() is True
    assert ns["_k8s_custom"].api_client.probe_count == 2  # 正向不缓存
    # 权限异常（403）：按组存在处理，走原逻辑（list 报错会打 ERROR 日志）
    ns["_k8s_custom"] = FakeCustom([403])
    assert ns["_er_api_present"]() is True
    print("PASS: 200 → 存在（不缓存）；403 → 按存在处理")


if __name__ == "__main__":
    test_er_api_probe_404_cached()
    test_er_api_probe_ok_and_403()
    print("\n全部测试通过")
