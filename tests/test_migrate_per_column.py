# 迁移逐列判断（#50：只为缺失列执行 ALTER，避免 no-op 全表锁风暴）的单元测试。
#
# 与 test_binding_sync.py 同一做法：exec server.py 到独立命名空间（注释掉
# 模块级 _init_db），只测纯函数。
#
# 运行：
#     python3 tests/test_migrate_per_column.py
#     pytest tests/test_migrate_per_column.py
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


def test_needed_migrate_sql():
    ns = _load_server_ns()
    all_cols = {col for col, _ in ns["_MIGRATE_COLUMNS"]}

    # schema 完整：零条 DDL（旧实现对已存在的列也要重放 no-op ALTER）
    assert ns["_needed_migrate_sql"](all_cols) == []

    # 全空（新库 / 假设表被清）：全部 DDL，且每条 DDL 提到自己的列名
    ddls = ns["_needed_migrate_sql"](set())
    assert len(ddls) == len(all_cols)
    for col, ddl in ns["_MIGRATE_COLUMNS"]:
        assert col in ddl

    # 部分缺失：只出缺失列的 DDL（本次事故场景：只缺 _pod_created）
    out = ns["_needed_migrate_sql"](all_cols - {"_pod_created"})
    assert out == [
        "ALTER TABLE pod_history ADD COLUMN IF NOT EXISTS _pod_created TEXT DEFAULT ''"]

    # 漂移守卫：迁移列表覆盖的列必须在 _REQUIRED_COLUMNS 里
    # （否则加列后 _schema_ready 仍不通过，启动会 fatal）
    assert all_cols <= set(ns["_REQUIRED_COLUMNS"]), \
        set(all_cols) - set(ns["_REQUIRED_COLUMNS"])
    print(f"PASS: 迁移逐列筛选（{len(all_cols)} 列；缺一列只出一条 DDL）")


if __name__ == "__main__":
    test_needed_migrate_sql()
    print("\n全部测试通过")
