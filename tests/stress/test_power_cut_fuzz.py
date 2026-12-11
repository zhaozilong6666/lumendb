"""模型级掉电模糊测试：在**任意一次 fsync** 处断电，库必须等于"所有已返回的提交"。

已有的两个崩溃测试各有盲区：

* `tests/crash/test_recovery.py`：固定场景，覆盖"想得到"的崩溃点；
* `tests/stress/test_random_crash.py`：随机操作 + 模型比对，但它的"崩溃"是
  ``wal.flush(); dm.close()``——数据**全部持久**，所以它只测了"事务做到一半
  被 undo"，永远测不到"已确认的提交丢了"和"WAL 尾部撕裂"。

这里补的就是那两件：用 `tests/crash/power_cut.py` 的真掉电模型（只有 ``os.fsync``
过的字节能活下来），把断电点放在**第 N 次 fsync**上（N 由种子决定），并且可以
让那一次 fsync 只写进一半字节（模拟写到一半断电）。

判据是**等式**，不是"能打开就行"：

1. 同步提交承诺"返回即落盘"，所以恢复后的内容必须**精确等于**所有已经返回成功的
   语句（含 COMMIT）的效果；
2. 外键不能悬空（级联删除要么整条链路都在，要么整条都没有）；
3. 再重开一次必须完全一样（恢复是幂等的）。

用法与失败复现：失败信息里带 ``seed`` 与 ``cut_at``，重跑同一对即可得到同一条
操作序列与同一个断电点。
"""

from __future__ import annotations

import random

import pytest

from lumendb.engine.database import Database
from lumendb.errors import TableNotFoundError
from lumendb.integrity import check_open_database

from tests.crash.power_cut import PowerCut, PowerCutController, detach


SETUP = (
    "CREATE TABLE p (id INT PRIMARY KEY, v TEXT)",
    "CREATE TABLE c (id INT PRIMARY KEY, pid INT REFERENCES p(id) ON DELETE CASCADE)",
)


class Model:
    """测试侧维护的"已返回语句"的效果。"""

    def __init__(self) -> None:
        self.p: dict[int, str] = {}
        self.c: dict[int, int] = {}
        self.next_p = 1
        self.next_c = 1
        self.ddl = 0


def _apply(model: Model, statement: str, staged: list[tuple]) -> None:
    """把一条**已经成功返回**的语句应用到模型。"""
    for change in staged:
        model, kind, args = change
        if kind == "p_insert":
            key, value = args
            model.p[key] = value
        elif kind == "p_update":
            key, value = args
            model.p[key] = value
        elif kind == "p_delete":
            (key,) = args
            model.p.pop(key, None)
            for cid, pid in list(model.c.items()):
                if pid == key:  # ON DELETE CASCADE
                    model.c.pop(cid, None)
        elif kind == "c_insert":
            cid, pid = args
            model.c[cid] = pid
        elif kind == "c_delete":
            (cid,) = args
            model.c.pop(cid, None)


def _pick_work(
    db: Database,
    model: Model,
    rng: random.Random,
    staged: list[tuple],
    *,
    in_transaction: bool = False,
) -> str:
    """挑一条语句并执行；返回 SQL（模型由调用方在校验通过后应用）。"""
    choices = ["insert_p", "update_p", "delete_p", "insert_c", "delete_c", "index"]
    # VACUUM 会重排/回收堆页、登记空闲表，是崩溃后最容易出事的地方；它不改
    # 逻辑行，模型不用动，所以放进负载。但只放在自动提交语句里：并发写模式
    # 拒绝显式事务内 VACUUM（逻辑回滚还原不了物理回收，executor._vacuum），
    # 串行模式虽然允许，混进同一条掉电负载也只会把测试目标搅成"事务内维护"，
    # 事务内的语义由 tests/unit/test_concurrent_dml.py 单独覆盖。
    # 并发模式下自动提交 VACUUM 执行期会强制记物理原像（executor.run 的
    # _structural_undo），否则断电后 loser 无法撤销半截索引重建。
    if not in_transaction:
        choices.append("vacuum")
    action = rng.choice(choices)

    if action == "insert_p":
        key = model.next_p
        model.next_p += 1
        value = f"v{key}"
        staged.append((model, "p_insert", (key, value)))
        return f"INSERT INTO p VALUES ({key}, '{value}')"
    if action == "update_p" and model.p:
        key = rng.choice(sorted(model.p))
        value = f"u{key}_{rng.randrange(100)}"
        staged.append((model, "p_update", (key, value)))
        return f"UPDATE p SET v = '{value}' WHERE id = {key}"
    if action == "delete_p" and len(model.p) > 1:
        key = rng.choice(sorted(model.p))
        staged.append((model, "p_delete", (key,)))
        return f"DELETE FROM p WHERE id = {key}"
    if action == "insert_c" and model.p:
        pid = rng.choice(sorted(model.p))
        cid = model.next_c
        model.next_c += 1
        staged.append((model, "c_insert", (cid, pid)))
        return f"INSERT INTO c VALUES ({cid}, {pid})"
    if action == "delete_c" and model.c:
        cid = rng.choice(sorted(model.c))
        staged.append((model, "c_delete", (cid,)))
        return f"DELETE FROM c WHERE id = {cid}"
    if action == "vacuum":
        return "VACUUM p"
    # 兜底：给父表加一个索引，专门压目录的崩溃恢复
    model.ddl += 1
    return f"CREATE INDEX IF NOT EXISTS idx_p_v_{model.ddl} ON p (v)"


def _run_workload(path, seed: int, cut_at: int | None, fraction: float):
    """跑一遍工作负载；返回 (模型, 是否真的断电, 控制器)。

    断电之后引擎可能还会抛别的东西——例如 abort 的页级 undo 又撞上断电，会被
    包成 ``TransactionError("撤销回调失败")``。这是**真实磁盘错误时的正确行为**，
    但在这里它只意味着"进程已经死了"，所以 ``controller.dead`` 之后任何异常都
    当作断电收尾，不再当成失败。
    """
    controller = PowerCutController(path, cut_at=cut_at, cut_fraction=fraction)
    model = Model()
    db = None
    try:
        with controller:
            # 缓冲池故意压到很小：只有真的发生页淘汰，才会走到
            # ``BufferPool.flush_page``（也就是 WAL 规则那条路径）。池子够大时
            # 整条工作负载所有页都留在内存里，WAL 规则一次都不会被踩到——
            # 变异检查（把 flush_upto 去掉）当时没打红就是这个原因。
            db = Database(path, pool_size=3)
            # 构造期（含一次空库恢复）的 fsync 不计入断电点：那是"启动期断电"，
            # 是另一个场景。干跑与正式跑都从这里归零，编号才对得上。
            controller.fsyncs = 0
            rng = random.Random(seed)
            for sql in SETUP:
                db.execute_one(sql)
            for _ in range(rng.randint(8, 18)):
                transactions = rng.random() < 0.3
                staged: list[tuple] = []      # 显式事务：COMMIT 时才生效
                if transactions:
                    db.execute_one("BEGIN")
                for _ in range(rng.randint(1, 3)):
                    one: list[tuple] = []
                    sql = _pick_work(db, model, rng, one, in_transaction=transactions)
                    db.execute_one(sql)
                    if transactions:
                        staged.extend(one)
                    else:
                        # 自动提交：这条语句返回就意味着它已经提交并落盘。
                        _apply(model, "", one)
                if transactions:
                    outcome = rng.choice(["COMMIT", "COMMIT", "ROLLBACK"])
                    db.execute_one(outcome)
                    if outcome == "COMMIT":
                        _apply(model, "", staged)
    except BaseException:
        if not controller.dead:
            if db is not None:
                try:
                    db.close()
                except Exception:
                    pass
            raise
        if db is None:
            # 断电落在 Database() 构造期：锁与句柄可能还没交出来，
            # 这时只需要丢掉缓冲的 WAL 字节（下面重开由用例负责）。
            controller.crash()
        else:
            detach(db, controller)
        return model, True, controller.fsyncs
    total = controller.fsyncs
    controller.uninstall()
    db.close()
    return model, False, total


def _assert_structurally_sound(path) -> None:
    """掉电恢复之后，除了"行对得上"，结构也必须干净。

    行级等式只说明**这张表**的数据对；它盖不住"页链断在中间""索引漏了一条"
    "空闲表把活页登记成可复用"——这些能在库"看起来正常"的情况下潜伏很久，
    直到某次分配写到那块空间上。所以每一次掉电恢复都跑一遍完整性检查。
    """
    db = Database(path)
    try:
        report = check_open_database(db, path=str(path))
    finally:
        db.close()
    if not report.ok:
        detail = " ；".join(
            f"[{f.code}] {f.detail}" for f in report.findings[:8]
        )
        raise AssertionError(
            f"掉电恢复后结构损坏（{len(report.findings)} 处）：{detail}"
        )


def _read(path) -> tuple[dict[int, str], dict[int, int]]:
    """读回两张表；表**可能合法地不存在**（断电点落在 CREATE TABLE 之前）。

    允许空表不等于放宽判据：调用方拿它跟模型做等式比较，如果模型里有行而表没了，
    比较照样失败——那才是"已返回的提交丢了"。
    """
    db = Database(path)
    try:
        p: dict[int, str] = {}
        c: dict[int, int] = {}
        try:
            p = {row[0]: row[1] for row in db.execute_one("SELECT id, v FROM p").rows}
            c = {row[0]: row[1] for row in db.execute_one("SELECT id, pid FROM c").rows}
        except TableNotFoundError:
            return {}, {}
        return p, c
    finally:
        db.close()


def _count_fsyncs(tmp_path, seed: int) -> int:
    """干跑一遍数出工作负载里的 fsync 次数，用来挑断电点。

    直接复用 ``_run_workload``：**不要**再写一份"同样的工作负载"。我第一版就是这么
    干的，结果两份实现漂了 2 次 fsync（一份把关库的 fsync 也算进去、一份没有），
    断电点编号对不上——用例报的是"没有触发断电"，看起来像产品问题。
    """
    _, cut, total = _run_workload(tmp_path / f"count-{seed}", seed, None, 0.0)
    assert not cut
    return total


#: 已知会红的种子：带 VACUUM 的负载在掉电后丢已提交的行（表现为悬空外键）。
#: 已经排除"掉电模型/事务内 VACUUM/回滚 DELETE 的 undo/VACUUM 本身/跨页
#: compaction"，并已定位到**版本链断了**（`scripts/repro_power_cut.py --seed 5
#: --pages` 可见：新版本 xmin 属于已回滚事务、prev=INVALID，旧的已提交版本
#: 不可达）。
#:
#: seed 5 曾因此红；恢复侧"条件 undo 剥 pageLSN 再比较"落地后，undo 不再被
#: 跳过，seed 5 全部断电点转绿，已移出本表。seed 4 的根因是掉电模型自身：
#: 断电后 ``PowerCutController.fsync`` 静默成功，abort/清理路径于是把
#: pageLSN 指向"已丢失日志"的数据页写进数据文件；恢复按 loser 二次 undo，
#: 恰好命中 page 3 槽目录 after image 的字节巧合，截掉已提交版本。模型改为
#: 断电后 fsync 一律抛 ``PowerCut``（真实掉电不会给进程第二次机会）后，
#: seed 4 全部 68 个断电点（含撕裂）转绿。
#:
#: 一键重放（失败时会打出模型、实际内容、fsck 发现与堆页链）：
#:     python scripts/repro_power_cut.py --seed 4 --pages
KNOWN_BAD_SEEDS: set[int] = set()


@pytest.mark.parametrize("seed", range(8))
def test_power_cut_at_any_fsync_matches_returned_commits(tmp_path, seed):
    if seed in KNOWN_BAD_SEEDS:
        pytest.xfail(
            "带 VACUUM 的负载在掉电后丢已提交行（悬空外键），触发条件未收窄"
        )
    total = _count_fsyncs(tmp_path, seed)
    assert total > 0, "工作负载一次 fsync 都没有，用例本身失效"

    rng = random.Random(10_000 + seed)
    # 每个种子挑 4 个断电点，覆盖"早/中/晚/最后一次"；一半模拟写到一半撕裂。
    points = sorted({1, max(1, total // 3), max(1, 2 * total // 3), total})
    for cut_at in points:
        for fraction in (0.0, 0.5):
            path = tmp_path / f"s{seed}-cut{cut_at}-f{int(fraction * 100)}"
            model, cut, _ = _run_workload(path, seed, cut_at, fraction)
            assert cut, (
                f"seed={seed} cut_at={cut_at} 没有触发断电（总数 {total}）——"
                "断电点漂了，用例失去意义"
            )
            p, c = _read(path)
            assert p == model.p, (
                f"seed={seed} cut_at={cut_at} fraction={fraction}："
                f"父表与已返回的提交不一致\n实际={p}\n期望={model.p}"
            )
            assert c == model.c, (
                f"seed={seed} cut_at={cut_at} fraction={fraction}："
                f"子表与已返回的提交不一致\n实际={c}\n期望={model.c}"
            )
            # 外键不得悬空（级联要么整条在、要么整条没）
            dangling = {cid: pid for cid, pid in c.items() if pid not in p}
            assert not dangling, (
                f"seed={seed} cut_at={cut_at}：掉电后出现悬空外键 {dangling}"
            )
            _assert_structurally_sound(path)
            # 再开一次必须完全一样：恢复是幂等的
            p2, c2 = _read(path)
            assert (p2, c2) == (p, c), (
                f"seed={seed} cut_at={cut_at}：二次重开的库与第一次不同（恢复不幂等）"
            )


def test_torn_wal_tail_is_truncated_not_trusted(tmp_path):
    """撕裂的尾记录必须被 CRC 判出来并截断，而不是被当成合法记录重放。"""
    total = _count_fsyncs(tmp_path, 3)
    assert total >= 2, "至少需要两次 fsync 才能制造「前面完好、最后一截撕裂」"
    path = tmp_path / "torn"
    model, cut, _ = _run_workload(path, 3, total, 0.5)
    assert cut
    p, c = _read(path)
    assert p == model.p and c == model.c
    _assert_structurally_sound(path)
    # 撕裂之后还能继续用这个库写（说明不是"读到哪儿算哪儿"）
    db = Database(path)
    try:
        db.execute_one("INSERT INTO p VALUES (99999, 'after-torn')")
        assert db.execute_one("SELECT count(*) FROM p WHERE id = 99999").rows == [(1,)]
    finally:
        db.close()


def test_uncommitted_dirty_pages_never_survive_power_cut(tmp_path):
    """WAL 规则的定向用例：未提交的脏页被淘汰写盘时，必须先把它自己的日志刷下去。

    这是整个崩溃恢复的支点，而**模糊测试抓不住它**：模糊测试靠"恰好发生页淘汰"
    撞上这个窗口，而这里的池子只有 3 页，一个 30 行的未提交事务必然把脏页挤出去。

    去掉 ``BufferPool.flush_page`` 里的 ``wal.flush_upto(page_lsn)`` 之后，页会带着
    一个"日志里没有"的 pageLSN 落到磁盘上，恢复既 redo 不了也 undo 不了——未提交
    的行就活了。这条用例就是钉这个的。
    """
    path = tmp_path / "db"
    controller = PowerCutController(path)
    with controller:
        db = Database(path, pool_size=3, checkpoint_wal_bytes=0)
        db.execute_one("CREATE TABLE t (id INT PRIMARY KEY, v TEXT)")
        db.txns.flush_now()  # 先把建表落盘，后面只看未提交的行
        db.execute_one("BEGIN")
        # 每行 200 字节、200 行 ≈ 40KB ≈ 10 个堆页，池子只有 3 页——中间必然
        # 把装着**未提交**行的脏页挤出去写盘。（第一版只写 30 行小文本，一行都
        # 没跨页，根本没发生淘汰，用例等于什么都没测，变异检查照样绿。）
        payload = "u" * 200
        for i in range(200):
            db.execute_one(f"INSERT INTO t VALUES ({i}, '{payload}')")
        detach(db, controller)

    _assert_structurally_sound(path)
    db = Database(path)
    try:
        rows = db.execute_one("SELECT id FROM t").rows
        assert rows == [], f"未提交的行在掉电后活了：{rows[:8]}…（WAL 规则被绕过）"
        # 库仍然可用
        db.execute_one("INSERT INTO t VALUES (999, 'after')")
        assert db.execute_one("SELECT count(*) FROM t").rows == [(1,)]
    finally:
        db.close()
