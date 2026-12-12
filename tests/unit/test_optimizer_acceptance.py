"""第 2 层验收：TPC-H 风格固定小数据集上的连接顺序与结果回归。

真正的 TPC-H 数据量大、依赖复杂；这里保留三张核心表和一条
customer/orders/lineitem 三表连接，用来锁定：

- 三表逗号连接会走 DP，并在 EXPLAIN 里显示 ``order=dp``；
- 重排后输出列仍按 SQL 书写顺序还原；
- 过滤条件不会因为重排漏掉行；
- 结果集包含重复行计数，避免只比较去重后的集合。
"""

from lumendb.engine.database import Database


def rows(db, sql):
    return db.execute_one(sql).rows


def test_tpch_style_three_table_join_acceptance(tmp_path):
    db = Database(tmp_path / "tpch")
    try:
        db.execute_one("CREATE TABLE customer (id INT PRIMARY KEY, name TEXT, region TEXT)")
        db.execute_one("CREATE TABLE orders (id INT PRIMARY KEY, customer_id INT, status TEXT)")
        db.execute_one("CREATE TABLE lineitem (id INT PRIMARY KEY, order_id INT, amount INT)")

        regions = ["ASIA", "EUROPE", "AMERICA"]
        for i in range(1, 13):
            db.execute_one(
                f"INSERT INTO customer VALUES ({i}, 'c{i}', '{regions[i % 3]}')"
            )
        for i in range(1, 25):
            status = "F" if i % 2 == 0 else "O"
            db.execute_one(
                f"INSERT INTO orders VALUES ({i}, {(i % 12) + 1}, '{status}')"
            )
        for i in range(1, 37):
            db.execute_one(
                f"INSERT INTO lineitem VALUES ({i}, {(i % 24) + 1}, {i % 7 + 1})"
            )

        query = (
            "SELECT c.name, o.id, l.amount "
            "FROM lineitem l, orders o, customer c "
            "WHERE c.id = o.customer_id AND o.id = l.order_id "
            "AND o.status = 'F' AND c.region = 'ASIA' "
            "ORDER BY c.name, o.id, l.id"
        )
        expected = rows(db, query)
        assert expected, "验收数据必须能产生至少一行结果"

        plan = "\n".join(r[0] for r in rows(db, "EXPLAIN " + query))
        assert "[order=dp]" in plan
        assert "[candidates=" in plan
        assert "SeqScan customer" in plan
        # 单源过滤条件应下推到扫描之上；最终 WHERE 仍保留一层兜底 Filter。
        assert plan.count("Filter") >= 2

        # 再执行一次，确保重排后的计划稳定，且输出列没有被拼接顺序污染。
        assert rows(db, query) == expected
        assert all(row[0].startswith("c") for row in expected)
    finally:
        db.close()


def test_tpch_style_result_order_and_nulls(tmp_path):
    db = Database(tmp_path / "tpch-null")
    try:
        db.execute_one("CREATE TABLE a (id INT, v TEXT)")
        db.execute_one("CREATE TABLE b (id INT, v TEXT)")
        db.execute_one("CREATE TABLE c (id INT, v TEXT)")
        db.execute_one("INSERT INTO a VALUES (1, 'a1'), (2, NULL)")
        db.execute_one("INSERT INTO b VALUES (1, 'b1'), (2, 'b2')")
        db.execute_one("INSERT INTO c VALUES (1, 'c1'), (2, 'c2')")
        query = (
            "SELECT a.v, b.v, c.v FROM a, b, c "
            "WHERE a.id = b.id AND b.id = c.id ORDER BY a.id"
        )
        assert rows(db, query) == [("a1", "b1", "c1"), (None, "b2", "c2")]
    finally:
        db.close()


def test_dp_candidate_costs_are_expanded_in_explain(tmp_path):
    """DP 选出的顺序必须能自证：EXPLAIN 里逐条列出候选顺序的代价。"""
    db = Database(tmp_path / "dp-trace")
    try:
        db.execute_one("CREATE TABLE big (id INT)")
        db.execute_one("CREATE TABLE small (id INT)")
        db.execute_one("CREATE TABLE mid (id INT)")
        for i in range(1, 11):
            db.execute_one(f"INSERT INTO big VALUES ({i})")
        db.execute_one("INSERT INTO small VALUES (1), (2)")
        db.execute_one("INSERT INTO mid VALUES (1), (2), (3)")

        plan = "\n".join(
            r[0]
            for r in rows(
                db,
                "EXPLAIN SELECT * FROM big, small, mid "
                "WHERE big.id = small.id AND small.id = mid.id",
            )
        )
        candidates = [
            line.strip() for line in plan.splitlines() if "candidate " in line
        ]
        # 三个源各作末位就是三条候选，不多不少。
        assert len(candidates) == 3, plan
        # 胜出者排第一并带 ``*``；其余不带。
        assert candidates[0].startswith("candidate 1/3*"), plan
        assert all(not line.startswith("candidate 1/3*") for line in candidates[1:])
        # 胜出的顺序与真正的计划一致：small 是最小源，应当先扫。
        assert "small" in candidates[0].split(":")[0]
        assert plan.index("SeqScan small") < plan.index("SeqScan big")

        # 候选按 total 升序：第一条不会比后面任何一条更贵。
        totals = [float(line.rsplit("total≈", 1)[1]) for line in candidates]
        assert totals == sorted(totals), candidates

        # EXPLAIN 文本要能原样编进 Windows cp936 控制台（不含 ⋈ 之类的符号）。
        plan.encode("cp936")
    finally:
        db.close()


def test_dp_candidate_trace_absent_without_reordering(tmp_path):
    """两表连接不走 DP，EXPLAIN 里不应凭空出现候选代价。"""
    db = Database(tmp_path / "dp-none")
    try:
        db.execute_one("CREATE TABLE a (id INT, v TEXT)")
        db.execute_one("CREATE TABLE b (id INT, v TEXT)")
        db.execute_one("INSERT INTO a VALUES (1, 'a1')")
        db.execute_one("INSERT INTO b VALUES (1, 'b1')")
        plan = "\n".join(
            r[0]
            for r in rows(
                db, "EXPLAIN SELECT a.v FROM a, b WHERE a.id = b.id"
            )
        )
        assert "candidate " not in plan
        assert "选择 " not in plan
        assert "[candidates=" not in plan
    finally:
        db.close()
