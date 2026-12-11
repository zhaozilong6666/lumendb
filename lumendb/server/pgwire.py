"""PostgreSQL v3 线协议服务端。

为什么值得做：数据库自研项目最容易停留在"跑测试的库"，接不上任何真实工具。
实现了 wire protocol 之后，``psql`` / DBeaver / Navicat / 任何 JDBC 驱动都能
直接连上来——演示效果和"这是一个真数据库"的说服力完全不同。

协议要点（v3，消息都以一个字节的类型码开头，后跟 int32 长度）：
- 客户端 StartupMessage 没有类型码，直接 长度 + 协议号 + 键值对；
- 认证走 ``AuthenticationOk``（trust 模式，不校验密码）；
- 简单查询 ``Q`` 的响应是 RowDescription + 若干 DataRow + CommandComplete + ReadyForQuery；
- 扩展查询 ``Parse/Bind/Describe/Execute/Sync`` 支持 ``$1`` 参数：Parse 记下客户端声明的
  参数类型 OID，Bind 把文本/二进制参数解码成 Python 值，绑定阶段折成字面量再执行。
"""

from __future__ import annotations

import asyncio
import functools
import os
from concurrent.futures import ThreadPoolExecutor
import struct
from dataclasses import dataclass, field
from typing import Any, Optional

from ..datatypes import DataType
from ..engine.database import Database, _STRUCTURAL_STATEMENTS
from ..engine.executor import ColumnMeta, Result, _SCHEMA_CHANGING_STATEMENTS
from ..errors import (
    ClientDisconnected,
    LumenError,
    NotSupportedError,
    ProtocolError,
    StorageError,
    TransactionError,
    UndefinedParameterError,
)
from ..sql.ast import (
    Begin,
    Commit,
    ReleaseSavepoint,
    Rollback,
    RollbackToSavepoint,
    Savepoint,
    Statement,
    Vacuum,
)
from ..sql.parser import parse_sql

PROTOCOL_VERSION = 196608  # 3.0
SSL_REQUEST_CODE = 80877103
CANCEL_REQUEST_CODE = 80877102

# 每个连接允许保留的协议对象；超过上限时要求客户端先 Close，避免长时间
# 运行的连接把预处理语句和门户无限增长。
MAX_PREPARED_STATEMENTS = 1024
MAX_PORTALS = 1024

# PostgreSQL 的类型 OID
_OID_BY_TYPE = {
    DataType.INT: 23,  # int4
    DataType.BIGINT: 20,  # int8
    DataType.FLOAT: 701,  # float8
    DataType.BOOLEAN: 16,  # bool
    DataType.TEXT: 25,  # text
    DataType.VARCHAR: 1043,  # varchar
}

_TYPLEN_BY_TYPE = {
    DataType.INT: 4,
    DataType.BIGINT: 8,
    DataType.FLOAT: 8,
    DataType.BOOLEAN: 1,
    DataType.TEXT: -1,
    DataType.VARCHAR: -1,
}


#: 纯读语句：不需要在提交点补检延迟约束。
_PURE_READ_STATEMENTS = {"Query", "Select", "Explain", "ShowTables", "ShowViews"}


@dataclass
class PreparedStatement:
    name: str
    sql: str
    #: Parse 阶段已经解析好的 AST；Execute 不再重新 parse
    parsed: Optional[Statement] = None
    #: 客户端在 Parse 里声明的参数类型 OID；0 表示"未指定"
    param_oids: list[int] = field(default_factory=list)


@dataclass
class Portal:
    name: str
    statement: PreparedStatement
    #: Bind 解码后的参数值
    params: list[Any] = field(default_factory=list)


@dataclass
class Session:
    database: Database
    prepared: dict[str, PreparedStatement] = field(default_factory=dict)
    portals: dict[str, Portal] = field(default_factory=dict)
    #: 扩展协议里"已经执行过、等 Sync 后一起回 ReadyForQuery"的状态
    in_extended: bool = False
    #: 每个连接自己的事务：多个连接各自 BEGIN 时不能共用同一个 Transaction
    txn: Optional[Any] = None
    #: 事务里出过错之后，PostgreSQL 语义是"只能 ROLLBACK"
    failed: bool = False
    #: 本连接自己的执行器：Executor 的语句状态（binder/参数/CTE 作用域）在
    #: 实例上，多个连接共用一个执行器时只能靠外层锁串行。每个会话一个执行器
    #: 是放开语句并发的前置条件（见 docs/concurrency.md）。
    executor: Optional[Any] = None

    def engine(self):
        if self.executor is None:
            self.executor = self.database.make_executor()
        return self.executor


def _describe_statement(session, statement, params):
    """在线程池里跑 ``Executor.describe``（首次调用会懒建会话执行器）。"""
    return session.engine().describe(statement, params)


class PGWireServer:
    def __init__(self, database: Database, host: str = "127.0.0.1", port: int = 5432) -> None:
        self.database = database
        self.host = host
        self.port = port
        #: 语句执行放线程池：语句本身是同步阻塞调用（扫页、锁 BufferPool、
        #: 拷贝行），留在事件循环线程里会把所有连接的网络 IO 一起卡住。
        #: 每个会话一个执行器（Cherry 的 326c0c6）是前提；只读语句不写 WAL
        #: （0bd8d2f）后，并发读的共享写点只剩 WAL 的 next_lsn 读取。
        self._pool: Optional[ThreadPoolExecutor] = None

    def _statement_pool(self) -> ThreadPoolExecutor:
        if self._pool is None:
            self._pool = ThreadPoolExecutor(
                max_workers=min(32, (os.cpu_count() or 4) + 4),
                thread_name_prefix="lumen-pg",
            )
        return self._pool

    async def _in_pool(self, fn, *args):
        loop = asyncio.get_running_loop()
        return await loop.run_in_executor(
            self._statement_pool(), functools.partial(fn, *args)
        )

    def shutdown(self) -> None:
        if self._pool is not None:
            self._pool.shutdown(wait=True)
            self._pool = None

    # ------------------------------------------------------------------

    async def serve_forever(self) -> None:
        server = await asyncio.start_server(self._handle, self.host, self.port)
        addrs = ", ".join(str(s.getsockname()) for s in server.sockets)
        print(f"LumenDB 正在监听 {addrs}")
        print(f"用 psql 连接：psql -h {self.host} -p {self.port} -U lumendb -d lumendb")
        try:
            async with server:
                await server.serve_forever()
        finally:
            self.shutdown()

    async def _handle(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        session = Session(database=self.database)
        try:
            await self._startup(reader, writer)
            while True:
                try:
                    kind, payload = await self._read_message(reader)
                except ClientDisconnected:
                    break
                keep_going = await self._dispatch(session, writer, kind, payload)
                if not keep_going:
                    break
        except ClientDisconnected:
            pass
        except Exception:  # pragma: no cover - 兜底，避免连接协程把服务器带崩
            pass
        finally:
            if session.txn is not None:
                try:
                    with self.database._write_lock:
                        self.database.txns.abort(session.txn)
                        self.database._exit_savepoint_mode(session.txn)
                except Exception:  # pragma: no cover
                    pass
                session.txn = None
            try:
                writer.close()
                await writer.wait_closed()
            except Exception:
                pass

    # ------------------------------------------------------------------
    # 读消息
    # ------------------------------------------------------------------

    async def _startup(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        length = struct.unpack("!i", await reader.readexactly(4))[0]
        if length < 8 or length > 65536:
            raise ProtocolError(f"StartupMessage 长度异常：{length}")
        body = await reader.readexactly(length - 4)
        code = struct.unpack("!i", body[:4])[0]

        if code == SSL_REQUEST_CODE:
            # 我们不做 TLS，回 'N' 让客户端退回明文
            writer.write(b"N")
            await writer.drain()
            return await self._startup(reader, writer)

        if code == CANCEL_REQUEST_CODE:
            raise ClientDisconnected()

        if code != PROTOCOL_VERSION:
            raise ProtocolError(
                f"不支持的协议版本 {code}",
                detail="本服务端只实现 PostgreSQL v3 协议",
            )

        params = _parse_startup_params(body[4:])
        self._client_encoding = params.get("client_encoding", "UTF8")

        self._send(writer, b"R", struct.pack("!i", 0))  # AuthenticationOk
        for key, value in (
            ("server_version", "14.0"),
            ("server_encoding", "UTF8"),
            ("client_encoding", "UTF8"),
            ("DateStyle", "ISO, MDY"),
            ("integer_datetimes", "on"),
            ("standard_conforming_strings", "on"),
        ):
            self._send(writer, b"S", _cstr(key) + _cstr(value))
        self._send(writer, b"K", struct.pack("!ii", 1234, 5678))
        self._send(writer, b"Z", b"I")
        await writer.drain()

    async def _read_message(self, reader: asyncio.StreamReader):
        try:
            kind = await reader.readexactly(1)
            length = struct.unpack("!i", await reader.readexactly(4))[0]
            payload = await reader.readexactly(length - 4)
        except (asyncio.IncompleteReadError, ConnectionResetError):
            raise ClientDisconnected()
        return kind, payload

    def _send(self, writer: asyncio.StreamWriter, kind: bytes, payload: bytes) -> None:
        writer.write(kind + struct.pack("!i", len(payload) + 4) + payload)

    # ------------------------------------------------------------------
    # 分派
    # ------------------------------------------------------------------

    async def _dispatch(self, session: Session, writer, kind: bytes, payload: bytes) -> bool:
        if kind == b"X":  # Terminate
            return False
        if kind == b"Q":
            sql = _decode_cstr(payload)
            await self._simple_query(session, writer, sql)
            return True
        if kind == b"P":
            await self._parse(session, writer, payload)
            return True
        if kind == b"B":
            await self._bind(session, writer, payload)
            return True
        if kind == b"D":
            await self._describe(session, writer, payload)
            return True
        if kind == b"E":
            await self._execute(session, writer, payload)
            return True
        if kind == b"S":  # Sync
            self._send_ready(session, writer)
            await writer.drain()
            return True
        if kind == b"H":  # Flush
            await writer.drain()
            return True
        if kind == b"C":  # Close
            await self._close(session, writer, payload)
            return True
        # 其它消息（如 Describe 变体）暂不实现，回 ReadyForQuery 保持连接
        self._send_ready(session, writer)
        await writer.drain()
        return True

    # -- 简单查询 -------------------------------------------------------

    def _run_statement(
        self,
        session: Session,
        statement: Statement,
        params: Optional[list[Any]] = None,
    ) -> Result:
        """执行一条已经解析好的语句，并维护会话事务状态。"""
        database = session.database
        if isinstance(statement, Begin):
            with database._write_lock:
                if database._closed:
                    raise StorageError("数据库已关闭")
                if session.txn is not None:
                    raise TransactionError(
                        "已经在事务中", hint="先 COMMIT 或 ROLLBACK"
                    )
                session.txn = database.txns.begin()
                session.failed = False
                return Result(tag="BEGIN")
        if isinstance(statement, (Commit, Rollback)):
            if database._closed:
                raise StorageError("数据库已关闭")
            if session.txn is None:
                raise TransactionError("没有活动事务")
            txn = session.txn
            # 保存点事务已经持有独占门；它可能是在另一个线程池 worker 里
            # 建的，不能再走 ``with database._write_lock`` 重新加锁（会自锁）。
            # 这里在独占门下直接校验/提交/回滚，最后统一放门。
            if getattr(txn, "physical_savepoint", False):
                session.txn = None
                try:
                    if isinstance(statement, Commit) and not session.failed:
                        try:
                            session.engine().validate_deferred_foreign_keys(txn)
                            session.engine().validate_deferred_unique_constraints(txn)
                        except BaseException:
                            database.txns.abort(txn)
                            raise
                        try:
                            database.commit_transaction(txn)
                        except BaseException:
                            if not getattr(txn, "commit_record_written", False):
                                database.txns.abort(txn)
                            raise
                        result = Result(tag="COMMIT")
                    else:
                        database.txns.abort(txn)
                        session.failed = False
                        result = Result(tag="ROLLBACK")
                finally:
                    database._exit_savepoint_mode(txn)
                session.portals.clear()
                # 独占门已放掉：提交点上推迟的自动回收在这里补收。
                database.run_pending_autovacuum()
                return result

            with database._write_lock:
                session.txn = None
                if isinstance(statement, Commit) and not session.failed:
                    # [Review-Fix] 线协议提交必须走与进程内提交相同的延迟约束
                    # 校验，否则 DEFERRABLE INITIALLY DEFERRED 的外键/唯一约束在
                    # psql/pgwire 连接上完全失效：提交时静默写入悬空引用。
                    try:
                        session.engine().validate_deferred_foreign_keys(txn)
                        session.engine().validate_deferred_unique_constraints(txn)
                    except BaseException:
                        database.txns.abort(txn)
                        database._exit_savepoint_mode(txn)
                        raise
                    try:
                        database.commit_transaction(txn)
                    finally:
                        database._exit_savepoint_mode(txn)
                    result = Result(tag="COMMIT")
                else:
                    # 失败事务里的 COMMIT 按 PostgreSQL 语义等价于 ROLLBACK
                    database.txns.abort(txn)
                    database._exit_savepoint_mode(txn)
                    session.failed = False
                    result = Result(tag="ROLLBACK")
                # 门户在事务结束时关闭；预处理语句仍然保留。
                session.portals.clear()
            # 写者锁已放掉：提交点上推迟的自动回收在这里补收。
            database.run_pending_autovacuum()
            return result

        if isinstance(statement, RollbackToSavepoint):
            with database._write_lock:
                if database._closed:
                    raise StorageError("数据库已关闭")
                if session.txn is None:
                    raise TransactionError("ROLLBACK TO 必须在事务中执行")
                database.txns.rollback_to(session.txn, statement.name)
                session.failed = False
                session.portals.clear()
                return Result(tag="ROLLBACK")

        if session.failed:
            raise TransactionError(
                "当前事务已失败",
                hint="执行 ROLLBACK 或 ROLLBACK TO SAVEPOINT 之后再继续",
            )

        if isinstance(statement, Savepoint):
            with database._write_lock:
                if database._closed:
                    raise StorageError("数据库已关闭")
                if session.txn is None:
                    raise TransactionError("SAVEPOINT 必须在事务中执行")
                database._enter_savepoint_mode(session.txn)
                database.txns.savepoint(session.txn, statement.name)
                return Result(tag="SAVEPOINT")

        if isinstance(statement, ReleaseSavepoint):
            with database._write_lock:
                if database._closed:
                    raise StorageError("数据库已关闭")
                if session.txn is None:
                    raise TransactionError("RELEASE 必须在事务中执行")
                database.txns.release(session.txn, statement.name)
                return Result(tag="RELEASE")

        if session.txn is not None:
            # 保存点事务持有写者锁且已置 ``_no_readers``：它自己的后续语句
            # 不能再进 read_guard，否则会等自己放行。
            if getattr(session.txn, "physical_savepoint", False):
                if database._closed:
                    raise StorageError("数据库已关闭")
                if type(statement).__name__ not in _PURE_READ_STATEMENTS:
                    database.assert_writable()
                return session.engine().run(statement, session.txn, params)
            if database._maybe_upgrade_logical_savepoint(statement, session.txn):
                if database._closed:
                    raise StorageError("数据库已关闭")
                if type(statement).__name__ not in _PURE_READ_STATEMENTS:
                    database.assert_writable()
                return session.engine().run(statement, session.txn, params)
            if isinstance(statement, Vacuum):
                database.wait_for_vacuum_window(session.txn.xid)
            # [Review-Fix] 线协议会话不经过 Database._run，写围栏必须在这里
            # 单独调用；提交点还有 TransactionManager.commit 的复检兜底。
            if type(statement).__name__ not in _PURE_READ_STATEMENTS:
                # 写语句要与 Database.close()/降级互斥；否则 close 在 flush
                # 之后仍可能有一条 INSERT 把页写到已关闭的句柄上。
                # 结构性语句（VACUUM/TRUNCATE/shadow heap 重写）还要与在途
                # 只读语句互斥：它们不拿写者锁，会扫到重排中的页。
                if (
                    database._concurrent_dml
                    and type(statement) in _SCHEMA_CHANGING_STATEMENTS
                ):
                    # 结构变更必须先挡住逻辑保存点的行 undo，否则 ALTER 改
                    # 行布局后保存点回滚会按新 schema 解码旧版本而报错。
                    guard = database.ddl_guard(session.txn, statement)
                else:
                    guard = (
                        database.read_guard()
                        if (
                            database._concurrent_dml
                            and type(statement).__name__ not in _STRUCTURAL_STATEMENTS
                        )
                        else (
                            database.exclusive_guard()
                            if type(statement).__name__ in _STRUCTURAL_STATEMENTS
                            else database._write_lock
                        )
                    )
                with guard:
                    database.assert_writable()
                    return session.engine().run(statement, session.txn, params)
            with database.read_guard():
                return session.engine().run(statement, session.txn, params)

        if type(statement).__name__ in _PURE_READ_STATEMENTS:
            # 自动提交的只读语句：不拿写者锁、不写 WAL（不会 fsync），
            # 只靠 read_guard 与 close()/降级互斥。
            with database.read_guard():
                txn = database.txns.begin(read_only=True)
                try:
                    result = session.engine().run(statement, txn, params)
                except BaseException:
                    database.txns.abort(txn)
                    session.portals.clear()
                    raise
                database.txns.commit(txn)
                session.portals.clear()
                return result

        if isinstance(statement, Vacuum):
            database.wait_for_vacuum_window(None)
        if (
            database._concurrent_dml
            and type(statement) in _SCHEMA_CHANGING_STATEMENTS
        ):
            guard = database.ddl_guard(None, statement)
        else:
            guard = (
                database.read_guard()
                if (
                    database._concurrent_dml
                    and type(statement).__name__ not in _STRUCTURAL_STATEMENTS
                )
                else (
                    database.exclusive_guard()
                    if type(statement).__name__ in _STRUCTURAL_STATEMENTS
                    else database._write_lock
                )
            )
        with guard:
            if database._closed:
                raise StorageError("数据库已关闭")
            txn = database.txns.begin()
            txn.statement_scoped = True
            try:
                if type(statement).__name__ not in _PURE_READ_STATEMENTS:
                    database.assert_writable()
                result = session.engine().run(statement, txn, params)
                # [Review-Fix] 隐式事务的提交点同样要补检延迟约束。否则单条
                # ``INSERT INTO child ...`` 就能写入一条没有父行的引用：
                # 校验被"延迟"了，而这条路径上根本没有人来补检。
                if type(statement).__name__ not in _PURE_READ_STATEMENTS:
                    session.engine().validate_deferred_foreign_keys(txn)
                    session.engine().validate_deferred_unique_constraints(txn)
            except BaseException:
                database.txns.abort(txn)
                # 隐式事务失败后同样没有仍然有效的门户。
                session.portals.clear()
                raise
            database.commit_transaction(txn)
            if isinstance(statement, Vacuum) and statement.shrink:
                # 截尾必须在提交点之后、且仍握着独占门时做；还有别人开着
                # 事务时它自己会保守跳过。
                result = database._shrink_after_commit(result)
            # 语句级隐式事务结束，关闭本次事务创建的门户。
            session.portals.clear()
        # 门已经放掉：提交点上推迟的自动回收现在可以安全地拿独占门。
        database.run_pending_autovacuum()
        return result

    def _run_statements(
        self, session: Session, sql: str, params: Optional[list[Any]] = None
    ) -> list[Result]:
        """按会话自己的事务状态执行若干语句。

        ``Database`` 只有一个 ``_txn`` 字段，适合单连接 CLI；线协议是多连接
        的，所以事务必须挂在 ``Session`` 上。否则 A 连接 BEGIN 之后，B 连接
        的查询会直接加入 A 的事务，读到未提交数据。
        """
        return [
            self._run_statement(session, statement, params)
            for statement in parse_sql(sql)
        ]

    def _send_ready(self, session: Session, writer) -> None:
        if session.failed:
            status = b"E"
        elif session.txn is not None:
            status = b"T"
        else:
            status = b"I"
        self._send(writer, b"Z", status)

    async def _simple_query(self, session: Session, writer, sql: str) -> None:
        if not sql.strip():
            self._send(writer, b"I", b"")
            self._send_ready(session, writer)
            await writer.drain()
            return
        try:
            results = await self._in_pool(self._run_statements, session, sql)
        except LumenError as exc:
            if session.txn is not None:
                session.failed = True
            self._send_error(writer, exc)
            self._send_ready(session, writer)
            await writer.drain()
            return
        except Exception as exc:  # pragma: no cover
            if session.txn is not None:
                session.failed = True
            self._send_error(writer, LumenError(str(exc)))
            self._send_ready(session, writer)
            await writer.drain()
            return

        for result in results:
            if result.columns:
                self._send_row_description(writer, result.columns)
                for row in result.rows:
                    self._send_data_row(writer, row)
            self._send(writer, b"C", _cstr(result.tag or "OK"))
        self._send_ready(session, writer)
        await writer.drain()

    # -- 扩展查询 -------------------------------------------------------

    async def _parse(self, session: Session, writer, payload: bytes) -> None:
        name, rest = _split_cstr(payload)
        sql, rest = _split_cstr(rest)
        nparams = struct.unpack("!h", rest[:2])[0]
        rest = rest[2:]
        oids = [
            struct.unpack("!I", rest[i * 4 : i * 4 + 4])[0] for i in range(nparams)
        ]
        # Parse 阶段就检查语法：PostgreSQL 的行为是"语法错在 Parse 就报"，
        # 而不是等到 Execute 才失败。
        try:
            statements = parse_sql(sql)
        except LumenError as exc:
            self._send_error(writer, exc)
            return
        if len(statements) != 1:
            self._send_error(
                writer,
                NotSupportedError(
                    "扩展协议一次只能准备一条语句",
                    detail=f"这次 Parse 里有 {len(statements)} 条语句",
                ),
            )
            return
        if (
            name not in session.prepared
            and len(session.prepared) >= MAX_PREPARED_STATEMENTS
        ):
            self._send_error(
                writer,
                ProtocolError(
                    f"每个连接最多保留 {MAX_PREPARED_STATEMENTS} 条预处理语句",
                    hint="关闭不再使用的预处理语句后再 Parse",
                ),
            )
            return
        old_statement = session.prepared.get(name)
        if old_statement is not None:
            # 同名 Parse 是重新定义语句；依赖旧定义的 portal 不能继续指向
            # 一个已经从字典里替换掉的对象。
            for portal_name, portal in list(session.portals.items()):
                if portal.statement is old_statement:
                    session.portals.pop(portal_name, None)
        session.prepared[name] = PreparedStatement(
            name=name,
            sql=sql,
            parsed=statements[0],
            param_oids=oids,
        )
        self._send(writer, b"1", b"")  # ParseComplete

    async def _bind(self, session: Session, writer, payload: bytes) -> None:
        portal_name, rest = _split_cstr(payload)
        stmt_name, rest = _split_cstr(rest)
        stmt = session.prepared.get(stmt_name)
        if stmt is None:
            self._send_error(writer, ProtocolError(f"未找到预处理语句 {stmt_name!r}"))
            return

        nformats = struct.unpack("!h", rest[:2])[0]
        rest = rest[2:]
        formats = [
            struct.unpack("!h", rest[i * 2 : i * 2 + 2])[0] for i in range(nformats)
        ]
        rest = rest[nformats * 2 :]
        nparams = struct.unpack("!h", rest[:2])[0]
        rest = rest[2:]
        raw_values: list[Optional[bytes]] = []
        for _ in range(nparams):
            size = struct.unpack("!i", rest[:4])[0]
            rest = rest[4:]
            if size < 0:
                raw_values.append(None)
            else:
                raw_values.append(rest[:size])
                rest = rest[size:]
        nresult_formats = struct.unpack("!h", rest[:2])[0]
        rest = rest[2:]
        result_formats = [
            struct.unpack("!h", rest[i * 2 : i * 2 + 2])[0]
            for i in range(nresult_formats)
        ]
        if any(code != 0 for code in result_formats):
            self._send_error(
                writer,
                NotSupportedError(
                    "暂不支持二进制结果格式",
                    hint="客户端请用文本格式（format code 0）请求结果",
                ),
            )
            return
        if nparams != len(stmt.param_oids):
            self._send_error(
                writer,
                ProtocolError(
                    f"Bind 给了 {nparams} 个参数，但语句声明了 {len(stmt.param_oids)} 个",
                ),
            )
            return
        try:
            values = _decode_params(stmt.param_oids, formats, raw_values)
        except LumenError as exc:
            self._send_error(writer, exc)
            return
        if (
            portal_name not in session.portals
            and len(session.portals) >= MAX_PORTALS
        ):
            self._send_error(
                writer,
                ProtocolError(
                    f"每个连接最多保留 {MAX_PORTALS} 个门户",
                    hint="关闭不再使用的门户后再 Bind",
                ),
            )
            return
        session.portals[portal_name] = Portal(
            name=portal_name, statement=stmt, params=values
        )
        self._send(writer, b"2", b"")  # BindComplete

    async def _describe(self, session: Session, writer, payload: bytes) -> None:
        kind = payload[:1]
        name, _ = _split_cstr(payload[1:])
        if kind == b"S":
            stmt = session.prepared.get(name)
            if stmt is None:
                self._send_error(writer, ProtocolError(f"未找到预处理语句 {name!r}"))
                return
            self._send_parameter_description(writer, stmt.param_oids)
            # 没有参数的语句可以在 Parse 之后直接静态描述。带 $n 的语句
            # 用声明过的占位参数做绑定：Binding 只需要值的类型，不需要真实
            # 数据，所以 NULL 占位足够，既不会执行 DML，也能返回列元数据。
            placeholders = [None] * len(stmt.param_oids)
            try:
                columns = await self._in_pool(
                    _describe_statement, session, stmt.parsed, placeholders
                )
            except UndefinedParameterError:
                columns = []
            except LumenError as exc:
                self._send_error(writer, exc)
                return
            if columns:
                self._send_row_description(writer, columns, include_header=True)
            else:
                self._send(writer, b"n", b"")
            return
        portal = session.portals.get(name)
        if portal is None:
            self._send_error(writer, ProtocolError(f"未找到门户 {name!r}"))
            return
        # 只绑定、不执行：Describe 不能产生 DML 副作用。以前这里执行一次
        # 拿列信息，导致同一条 INSERT 在 Describe + Execute 中执行两次。
        try:
            columns = await self._in_pool(
                _describe_statement, session, portal.statement.parsed, portal.params
            )
        except LumenError as exc:
            self._send_error(writer, exc)
            return
        if columns:
            self._send_row_description(writer, columns, include_header=True)
        else:
            self._send(writer, b"n", b"")  # NoData

    async def _close(self, session: Session, writer, payload: bytes) -> None:
        kind = payload[:1]
        name, _ = _split_cstr(payload[1:])
        if kind == b"S":
            stmt = session.prepared.pop(name, None)
            if stmt is not None:
                # 关闭预处理语句时，按 PostgreSQL 语义一并关闭由它创建的门户。
                for portal_name, portal in list(session.portals.items()):
                    if portal.statement is stmt:
                        session.portals.pop(portal_name, None)
        elif kind == b"P":
            session.portals.pop(name, None)
        else:
            self._send_error(
                writer,
                ProtocolError(
                    f"Close 的目标类型 {kind!r} 非法",
                    hint="Close 的目标类型必须是 S（语句）或 P（门户）",
                ),
            )
            return
        self._send(writer, b"3", b"")  # CloseComplete

    async def _execute(self, session: Session, writer, payload: bytes) -> None:
        portal_name, rest = _split_cstr(payload)
        portal = session.portals.get(portal_name)
        if portal is None:
            self._send_error(writer, ProtocolError(f"未找到门户 {portal_name!r}"))
            return
        try:
            result = await self._in_pool(
                self._run_statement, session, portal.statement.parsed, portal.params
            )
        except LumenError as exc:
            self._send_error(writer, exc)
            return
        if result.columns:
            for row in result.rows:
                self._send_data_row(writer, row)
        self._send(writer, b"C", _cstr(result.tag or "OK"))

    def _send_parameter_description(self, writer, oids: list[int]) -> None:
        payload = struct.pack("!h", len(oids)) + b"".join(
            struct.pack("!I", oid) for oid in oids
        )
        self._send(writer, b"t", payload)

    # -- 结果与错误 -----------------------------------------------------

    def _send_row_description(
        self, writer, columns: list[ColumnMeta], include_header: bool = False
    ) -> None:
        parts = [struct.pack("!h", len(columns))]
        for col in columns:
            oid = _OID_BY_TYPE.get(col.type.kind, 25)
            typlen = _TYPLEN_BY_TYPE.get(col.type.kind, -1)
            parts.append(
                _cstr(col.name)
                + struct.pack("!IhIhih", 0, 0, oid, typlen, -1, 0)
            )
        self._send(writer, b"T", b"".join(parts))

    def _send_data_row(self, writer, row: tuple) -> None:
        parts = [struct.pack("!h", len(row))]
        for value in row:
            if value is None:
                parts.append(struct.pack("!i", -1))
            else:
                text = _format_value(value).encode("utf-8")
                parts.append(struct.pack("!i", len(text)) + text)
        self._send(writer, b"D", b"".join(parts))

    def _send_error(self, writer, exc: LumenError) -> None:
        fields = [b"S" + _cstr("ERROR"), b"V" + _cstr("ERROR")]
        fields.append(b"C" + _cstr(exc.sqlstate))
        fields.append(b"M" + _cstr(exc.message))
        if exc.detail:
            fields.append(b"D" + _cstr(exc.detail))
        if exc.hint:
            fields.append(b"H" + _cstr(exc.hint))
        self._send(writer, b"E", b"".join(fields) + b"\x00")


# ---------------------------------------------------------------------------
# 编解码辅助
# ---------------------------------------------------------------------------


def _cstr(text: str) -> bytes:
    return text.encode("utf-8") + b"\x00"


def _decode_cstr(payload: bytes) -> str:
    return payload.rstrip(b"\x00").decode("utf-8", errors="replace")


def _split_cstr(payload: bytes) -> tuple[str, bytes]:
    index = payload.find(b"\x00")
    if index < 0:
        return _decode_cstr(payload), b""
    return payload[:index].decode("utf-8", errors="replace"), payload[index + 1 :]


def _parse_startup_params(body: bytes) -> dict[str, str]:
    result: dict[str, str] = {}
    for chunk in body.split(b"\x00"):
        if not chunk:
            continue
        key, _, value = chunk.partition(b"\x00") if b"\x00" in chunk else (chunk, b"", b"")
        result[key.decode("utf-8", "replace")] = value.decode("utf-8", "replace")
    return result


def _format_value(value: Any) -> str:
    if isinstance(value, bool):
        return "t" if value else "f"
    if isinstance(value, float) and value == int(value):
        return str(int(value)) if abs(value) < 1e16 else repr(value)
    return str(value)


# -- 参数解码 ------------------------------------------------------------

_OID_BOOL = 16
_OID_INT8 = 20
_OID_INT4 = 23
_OID_FLOAT4 = 700
_OID_FLOAT8 = 701
_OID_TEXT = 25
_OID_VARCHAR = 1043


def _decode_params(
    oids: list[int], formats: list[int], raw_values: list[Optional[bytes]]
) -> list[Any]:
    n = len(raw_values)
    if not formats:
        codes = [0] * n
    elif len(formats) == 1:
        codes = formats * n
    elif len(formats) == n:
        codes = formats
    else:
        raise ProtocolError(
            f"Bind 给了 {len(formats)} 个格式码，但参数有 {n} 个"
        )
    values: list[Any] = []
    for i, (oid, code, raw) in enumerate(zip(oids, codes, raw_values)):
        if raw is None:
            values.append(None)
            continue
        if code == 0:
            values.append(_decode_text_param(oid, raw, i))
        elif code == 1:
            values.append(_decode_binary_param(oid, raw, i))
        else:
            raise ProtocolError(f"参数格式码只能是 0（文本）或 1（二进制），收到 {code}")
    return values


def _decode_text_param(oid: int, raw: bytes, index: int) -> Any:
    try:
        text = raw.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise ProtocolError(
            f"参数 ${index + 1} 不是合法的 UTF-8 文本",
            detail=str(exc),
        ) from None
    stripped = text.strip()
    try:
        if oid == _OID_BOOL:
            low = stripped.lower()
            if low in ("t", "true", "1", "y", "yes", "on"):
                return True
            if low in ("f", "false", "0", "n", "no", "off"):
                return False
            raise ValueError
        if oid in (_OID_INT8, _OID_INT4):
            return int(stripped)
        if oid in (_OID_FLOAT4, _OID_FLOAT8):
            return float(stripped)
        if oid == 0:
            # 客户端没声明类型：按字面量推断，交给绑定阶段的类型检查兜底
            if stripped.lstrip("-").isdigit():
                return int(stripped)
            try:
                return float(stripped)
            except ValueError:
                return text
        return text
    except ValueError:
        raise ProtocolError(
            f"参数 ${index + 1} 的值 {text!r} 不能解析为 OID {oid} 对应的类型",
            hint="检查客户端声明的参数类型和实际值是否一致",
        ) from None


def _decode_binary_param(oid: int, raw: bytes, index: int) -> Any:
    try:
        if oid == _OID_BOOL:
            return raw != b"\x00"
        if oid == _OID_INT8:
            return struct.unpack("!q", raw)[0]
        if oid == _OID_INT4:
            return struct.unpack("!i", raw)[0]
        if oid == _OID_FLOAT4:
            return struct.unpack("!f", raw)[0]
        if oid == _OID_FLOAT8:
            return struct.unpack("!d", raw)[0]
        if oid in (_OID_TEXT, _OID_VARCHAR, 0):
            return raw.decode("utf-8")
    except (struct.error, UnicodeDecodeError) as exc:
        raise ProtocolError(
            f"参数 ${index + 1} 的二进制值长度或编码不合法",
            detail=str(exc),
        ) from None
    raise NotSupportedError(
        f"暂不支持用二进制格式传 OID {oid} 的参数",
        hint="改成文本格式（format code 0），或换成 INT/BIGINT/FLOAT/BOOL/TEXT",
    )


__all__ = ["PGWireServer", "Session"]
