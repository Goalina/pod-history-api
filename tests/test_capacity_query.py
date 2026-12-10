# 容量接口慢查询修复（#49：query_capacity_latest DISTINCT ON 化）的单元测试。
#
# 与 test_binding_sync.py 同一做法：exec server.py 到独立命名空间（注释掉
# 模块级 _init_db），FakeConn 捕获 SQL，只测形状不依赖真实 Postgres。
#
# 运行：
#     python3 tests/test_capacity_query.py
#     pytest tests/test_capacity_query.py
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


class FakeCur:
    def __init__(self):
        self.executed = []

    def execute(self, sql, params=None):
        self.executed.append((sql, params))
        return self

    def fetchall(self):
        return []

    def __enter__(self):
        return self

    def __exit__(self, *args):
        return False


class FakeConn:
    def __init__(self):
        self.cur = FakeCur()

    def cursor(self):
        return self.cur

    def commit(self):
        pass

    def rollback(self):
        pass


def test_capacity_latest_distinct_on():
    # 回归 #49：JOIN+GROUP BY 全表扫描宽行（~10 万行 × nodes 大 JSON，GB 级
    # IO，负载下 100s+）。必须 DISTINCT ON + (cluster, snapshot_time DESC)
    # 复合索引，每集群取最新一行即停。
    ns = _load_server_ns()
    conn = FakeConn()
    ns["_get_conn"] = lambda: conn
    ns["_put_conn"] = lambda c, error=False: None

    ns["query_capacity_latest"]()
    sql, params = conn.cur.executed[0]
    assert "DISTINCT ON (cluster)" in sql, sql
    assert "ORDER BY cluster, snapshot_time DESC" in sql, sql
    assert "GROUP BY" not in sql, sql  # 旧的子查询聚合应已移除
    # 执行计划依赖复合索引（混合方向排序，升序索引无法免排序）
    assert any("idx_cap_cluster_time" in s and "snapshot_time DESC" in s
               for s in ns["_CAPACITY_INDEXES_SQL"]), ns["_CAPACITY_INDEXES_SQL"]

    # cluster 过滤路径仍是同一条 DISTINCT ON SQL
    conn2 = FakeConn()
    ns["_get_conn"] = lambda: conn2
    ns["query_capacity_latest"](cluster_filter="gy-001")
    sql2, params2 = conn2.cur.executed[0]
    assert "DISTINCT ON (cluster)" in sql2 and "WHERE cluster = %s" in sql2
    assert params2 == ["gy-001"]
    print("PASS: query_capacity_latest DISTINCT ON + 复合索引形状")


if __name__ == "__main__":
    test_capacity_latest_distinct_on()
    print("\n全部测试通过")
