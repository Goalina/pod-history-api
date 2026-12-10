# 采集可靠性加固的单元测试（#52 客户端超时 / #53 心跳文件）。
#
# 与 test_binding_sync.py 同一做法：exec server.py 到独立命名空间
# （注释掉模块级 _init_db），只测纯逻辑 + 假 kubeconfig，不依赖真实 K8s。
#
# 运行：
#     python3 tests/test_k8s_timeout_heartbeat.py
#     pytest tests/test_k8s_timeout_heartbeat.py
import os
import tempfile

os.environ.setdefault("MODE", "api")
os.environ.setdefault("DATABASE_URL", "postgresql://unused@localhost/unused")

_SERVER_PY = os.path.join(os.path.dirname(__file__), "..", "server.py")


def _load_server_ns():
    src = open(_SERVER_PY, encoding="utf-8").read()
    src = src.replace("\n_init_db()\n", "\n# _init_db()  # neutralized for test\n")
    ns = {"__name__": "server_under_test"}
    exec(compile(src, "server.py", "exec"), ns)  # noqa: S102
    return ns


_KUBECONFIG = """apiVersion: v1
kind: Config
clusters:
- cluster:
    server: https://127.0.0.1:6443
  name: c
contexts:
- context:
    cluster: c
    user: u
  name: ctx
current-context: ctx
users:
- name: u
  user:
    token: t
"""


def test_k8s_client_timeout_wired():
    # 回归 #52：无超时客户端在集群 API 半开连接上永久挂死（4.5h 静默丢数
    # 事故根因）。_init_k8s 必须给连接池注入 connect/read 超时。
    ns = _load_server_ns()
    with tempfile.NamedTemporaryFile("w", suffix=".yaml", delete=False) as f:
        f.write(_KUBECONFIG)
        cfgpath = f.name
    try:
        ns["KUBECONFIG_PATH"] = cfgpath
        ns["_init_k8s"]()
        pool = ns["_k8s_core"].api_client.rest_client.pool_manager
        timeout = pool.connection_pool_kw.get("timeout")
        assert timeout is not None, "连接池未注入 timeout"
        assert timeout.connect_timeout == 10, f"connect 超时应为 10s: {timeout.connect_timeout}"
        assert timeout.read_timeout == 300, f"read 超时应为 300s: {timeout.read_timeout}"
    finally:
        os.unlink(cfgpath)
    print("PASS: K8s 客户端超时已注入（connect=10s, read=300s）")


def test_touch_heartbeat():
    # 回归 #53：心跳文件由各采集循环 touch，deploy.yaml 的 liveness 探针
    # 依据其新鲜度判断进程挂死。文件必须能被创建且幂等。
    ns = _load_server_ns()
    path = ns["_HEARTBEAT_FILE"]
    if os.path.exists(path):
        os.unlink(path)
    ns["_touch_heartbeat"]()
    assert os.path.exists(path), "心跳文件未创建"
    ns["_touch_heartbeat"]()
    assert os.path.exists(path), "心跳 touch 不幂等"
    os.unlink(path)
    print("PASS: 心跳文件创建与幂等")


if __name__ == "__main__":
    test_k8s_client_timeout_wired()
    test_touch_heartbeat()
    print("\n全部测试通过")
