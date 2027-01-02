# SQL 支持矩阵

原则：**支持的语法必须正确，不支持的语法必须明确报错**。不做静默容错。

## 支持

### DDL

```sql
CREATE TABLE t (
  id     INT PRIMARY KEY,
  name   VARCHAR(64) NOT NULL,
  age    INT DEFAULT 0,
  active BOOLEAN,
  email  TEXT UNIQUE
);
CREATE TABLE t2 (a INT, b INT, CONSTRAINT uq_ab UNIQUE (a, b));
CREATE TABLE t3 (a INT, b INT, PRIMARY KEY (a, b));
CREATE TABLE t4 (
  a INT CHECK (a > 0),
  b INT CONSTRAINT b_nonneg CHECK (b >= 0),
  CONSTRAINT ck_ab CHECK (a < b)
);
ALTER TABLE t4 ADD CONSTRAINT ck_extra CHECK (a < 100);
ALTER TABLE t4 DROP CONSTRAINT IF EXISTS ck_extra;
-- DROP CONSTRAINT ... CASCADE 可同时删除依赖该唯一键的外键
CREATE [UNIQUE] INDEX [IF NOT EXISTS] idx_name ON t (col [, col...]);
DROP TABLE [IF EXISTS] t;
DROP INDEX [IF EXISTS] idx_name [CASCADE];
ALTER TABLE t ADD [COLUMN] note TEXT;
ALTER TABLE t ADD [COLUMN] IF NOT EXISTS note TEXT;
ALTER TABLE t ADD COLUMN age INT DEFAULT 18;
ALTER TABLE t ALTER [COLUMN] age SET DEFAULT 21;
ALTER TABLE t ALTER [COLUMN] age DROP DEFAULT;
ALTER TABLE t ALTER [COLUMN] age SET NOT NULL;
ALTER TABLE t ALTER [COLUMN] age DROP NOT NULL;
ALTER TABLE t ALTER [COLUMN] age TYPE BIGINT;
ALTER TABLE t ALTER [COLUMN] age SET DATA TYPE TEXT USING age || '';
ALTER TABLE t DROP [COLUMN] note;
ALTER TABLE t DROP [COLUMN] IF EXISTS note;
ALTER TABLE t RENAME TO t2;
ALTER TABLE t2 RENAME [COLUMN] name TO label;
ALTER TABLE t2 RENAME CONSTRAINT uq_old TO uq_new;
CREATE TABLE t AS SELECT id, name FROM src WHERE age >= 18;
CREATE VIEW v AS SELECT id, name FROM t WHERE age >= 18;
CREATE VIEW v2 (user_id, user_name) AS SELECT id, name FROM t;
CREATE VIEW v3 AS WITH recent AS (SELECT id FROM t WHERE age >= 18) SELECT * FROM recent;
CREATE OR REPLACE VIEW v AS SELECT id FROM t;
DROP VIEW [IF EXISTS] v [CASCADE];
SHOW VIEWS;
DROP TABLE t [CASCADE];
```

`CREATE TABLE AS SELECT` 从查询输出推断列名和类型，只建普通可空列，不自动建
主键或索引；表达式需要显式 `AS` 别名，否则列名可能不是合法标识符（会明确报错）。
来源查询先物化再写入，因此 `CREATE TABLE t AS SELECT * FROM t` 的语义也是确定的。
`IF NOT EXISTS` 遇到同名表会跳过，不会覆盖原表。列级 `UNIQUE` 会为每个非主键
的唯一列建一个唯一索引（`NULL` 不参与唯一性比较）；复合唯一约束请用表级
`UNIQUE (a, b)` 或 `CREATE UNIQUE INDEX`。表级 `PRIMARY KEY (a, b)` 支持复合
主键，参与列自动变为 `NOT NULL`，并生成一个名为 `<table>_pkey`（或显式约束名）
的复合唯一索引。`UNIQUE` / `PRIMARY KEY` 都可声明 `DEFERRABLE [INITIALLY DEFERRED]`：
延迟唯一索引在事务内允许暂时出现重复键，由 `COMMIT` 或
`SET CONSTRAINTS ... IMMEDIATE` 扫描当前可见行统一校验，冲突时报
`DuplicateKeyError`；`NULL` 仍按 PostgreSQL 默认语义不参与唯一性比较。

`CHECK` 约束支持列级和表级声明，也支持 `CONSTRAINT name CHECK (...)` 命名。没有
显式名字时，列级约束自动命名为 `<table>_<column>_check`，表级约束自动命名为
`<table>_check_N`；自动名冲突会追加 `_2`，显式重名或与索引名冲突会在 DDL 阶段
报错。约束表达式以 token 切片持久化到目录，重开数据库后重新解析和绑定，不依赖
进程内缓存。所有 `INSERT`（含 `INSERT ... SELECT`、`DEFAULT VALUES`、`ON CONFLICT`）
以及 `UPDATE`/upsert 写路径都会统一校验；表达式必须返回 `BOOLEAN`（`NULL` 字面量
是 `UNKNOWN`，可通过），结果为 `FALSE` 才拒绝，`NULL`/`UNKNOWN` 视为通过，错误
SQLSTATE 为 `23514`。`ALTER TABLE ... ADD [CONSTRAINT name] CHECK (...)` 会先扫描
存量行，发现违反行时整体失败、不留下约束；`ADD COLUMN` 可以同时声明 CHECK，执行
器会把旧行补上默认值后扫描完整行，失败时不修改目录，默认值本身违反约束也会被
拒绝。`RENAME TO` / `RENAME COLUMN` 会同步重写 CHECK token 里的表限定符或列引用，
因此带 CHECK 的表可以正常重命名。`ALTER TABLE ... DROP CONSTRAINT [IF EXISTS] name`
支持删除 CHECK、UNIQUE 和 PRIMARY KEY：唯一/主键约束底层是索引，目录里的
`IndexDef.constraint_kind` 记录它是 `"UNIQUE"` 还是 `"PRIMARY"`，删除时同时移除
索引并持久化；删除主键还会清除 `primary_key` 标记，但保留列的 `NOT NULL`（与
PostgreSQL 一致）。事务 undo 会恢复 CHECK 字典、索引定义和主键标记。普通
`CREATE INDEX` 的 `constraint_kind` 为 `None`，`DROP CONSTRAINT` 会拒绝并提示改用
`DROP INDEX`；反过来 `DROP INDEX` 也拒绝约束索引，必须用 `DROP CONSTRAINT`。
`DROP CONSTRAINT ... CASCADE` 只级联删除依赖该 UNIQUE / PRIMARY KEY 的外键约束，
不会删除子表数据；`DROP INDEX ... CASCADE` 同理处理普通唯一索引。省略 `CASCADE`
时仍保守拒绝。

`ADD COLUMN` 不重写堆页：目录里增加列定义，旧记录读取时按 `DEFAULT`（没有默认值
则为 `NULL`）补齐，后续 `UPDATE`/`VACUUM` 会把该行写成新格式。`NOT NULL` 新列必须
带非空 `DEFAULT`；主键/唯一约束请先加普通列，再 `ALTER TABLE ... ADD [CONSTRAINT name]
UNIQUE (col...)` / `PRIMARY KEY (col...)` 或 `CREATE UNIQUE INDEX`。`ADD COLUMN IF NOT
EXISTS` 遇到同名列会跳过并返回 notice，不会比较新定义的类型；没有 `IF NOT EXISTS`
时同名列仍报错。`ALTER TABLE ... ADD UNIQUE` 会回填已有数据，
已有重复值时直接报错，不会留下半成品索引。

`ALTER [COLUMN] ... SET DEFAULT` / `DROP DEFAULT` 只修改目录里的默认值，不重写已有行；
后续 `INSERT` 省略该列时读取新默认值，已有行只有在 `UPDATE`/`VACUUM` 重写时才会
重新编码。默认值目前只支持字面常量，且会按列类型做一次转换校验。

`ALTER [COLUMN] ... SET NOT NULL` 会先扫描堆表确认该列没有 `NULL`，校验通过后只修改
目录约束并登记事务 undo；`DROP NOT NULL` 直接解除约束。两者都不重写已有行。主键列
天然要求 `NOT NULL`，因此主键列上的 `DROP NOT NULL` 会被拒绝。

`ALTER [COLUMN] ... TYPE target_type`（等价写法 `SET DATA TYPE target_type`）是完整
的表重写：先物化全部旧行；没有 `USING` 时逐行用目标类型的 `coerce` 预校验，有
`USING expr` 时用旧表 schema 绑定表达式并逐行求值，再对结果做目标类型校验收紧。
同时转换列默认值并用临时表定义编译/校验所有 CHECK；预校验通过后才把可见行写入
一棵新的堆页链（shadow heap），切换目录里的 `root_page`/`last_page`，然后按新
列类型重建全部索引。旧页链不再被引用，避免类型改变后扫描按新 schema 解码旧版本
字节；旧页空间目前不自动回收。转换失败、默认值不兼容、CHECK 违反、USING 产生
NULL 而列是 `NOT NULL`、或重建唯一索引时发现重复，整个语句失败并回滚，目录/旧堆/
索引都保持原样。只支持 `TypeSpec.coerce` 能接受的转换结果（如 INT→BIGINT/FLOAT、
BIGINT→INT 且值在范围内、可解析字符串→数值、TEXT↔VARCHAR 长度检查）；`USING`
可以写任意标量表达式，但不能包含聚合。这是 O(n) 操作，不适合在线大表；
`NULL`/`NOT NULL`、`DEFAULT` 与 CHECK 约束都会保留。

`ALTER TABLE ... DROP [COLUMN] [IF EXISTS] name` 也是 shadow heap 全表重写：先物化
全部可见行，按列位置裁掉目标列的值，再用临时表定义编译校验所有 CHECK，通过后把
新行写入新堆页链、切换 `root_page`/`last_page` 并重建全部索引；旧页链不再引用，
页空间暂不自动回收。为避免留下半可用目录，若目标列被任何索引/唯一约束引用（包括
主键），或 CHECK token 中出现该列的列引用，会直接报错，要求先 `DROP INDEX` /
`DROP CONSTRAINT`；表必须至少保留一列，不能删除最后一列。`IF EXISTS` 遇到不存在的
列返回 notice。事务回滚恢复列定义、根页和索引，旧堆页保持原样。视图的列级依赖目前
不追踪；删除被视图引用的列后，查询该视图会在绑定阶段报列不存在，需先删除/重建视图。

`RENAME TO` 只改目录中的表名，不搬移数据页；`RENAME [COLUMN] old TO new` 只改列名，
同步更新所有索引的列引用与 CHECK token 里的标识符，不重写堆记录。`RENAME CONSTRAINT
old TO new` 可以重命名 CHECK 约束或由 UNIQUE/PRIMARY KEY 创建的约束索引；普通
`CREATE INDEX` 建的索引不是表约束，会拒绝并提示使用索引管理接口。新名字在同一张
表的约束/索引命名空间内必须唯一；重命名只改目录，事务回滚恢复旧名字。重命名后旧名字
立即失效；客户端需要重新解析 SQL（已准备的语句不会自动改写）。表/列名冲突会明确报错。

外键约束支持列级 `REFERENCES` 和表级 `FOREIGN KEY`，例如：

```sql
CREATE TABLE parent (id INT PRIMARY KEY, code TEXT UNIQUE);
CREATE TABLE child (
  id INT PRIMARY KEY,
  pid INT REFERENCES parent(id),
  pcode TEXT,
  CONSTRAINT fk_child_parent FOREIGN KEY (pcode) REFERENCES parent(code)
);
ALTER TABLE child ADD CONSTRAINT fk_child_parent2
  FOREIGN KEY (pid) REFERENCES parent(id) ON DELETE SET NULL ON UPDATE CASCADE;
```

列级 `REFERENCES` 可省略被引用列（`pid INT REFERENCES parent`），此时取被引用表的
主键；表级约束也遵循同样规则。被引用列必须存在，并且上有 `UNIQUE` 或 `PRIMARY KEY`
索引；引用列与被引用列数量、顺序一致，类型必须完全相同。外键默认按 `MATCH
SIMPLE` 语义处理 NULL：本地键任一列为 `NULL` 时跳过检查；显式 `MATCH FULL`
则要求复合本地键全为 `NULL` 或全非 `NULL`，部分 `NULL` 直接抛
`ForeignKeyViolationError`（SQLSTATE `23503`）。`MATCH PARTIAL` 暂不支持。删除动作默认
`RESTRICT`，支持 `ON DELETE CASCADE` 递归删除子行、`ON DELETE SET NULL`
将匹配子行的外键列置为 `NULL`（可用 `SET NULL (col...)` 只置空指定列），以及
`ON DELETE SET DEFAULT` 将匹配子行的外键列
置为列默认值；更新被引用键默认 `RESTRICT`，支持 `ON UPDATE CASCADE` 递归同步
子行、`ON UPDATE SET NULL` 置空和 `ON UPDATE SET DEFAULT` 置为列默认值（多级链
和自引用链都会经过同一写路径）。`NO ACTION` 作为独立动作保留，缺省检查是立即的；
`DEFERRABLE INITIALLY DEFERRED` 可把 `INSERT` / `UPDATE` 的存在性检查和 `NO ACTION`
父行删除/更新检查推迟到 `COMMIT`，因此同一事务内可以先插入子行、再插入父行。
`DEFERRABLE INITIALLY IMMEDIATE` 仍按语句立即检查；`RESTRICT` 始终立即，
`CASCADE` / `SET NULL` / `SET DEFAULT` 动作也始终立即执行。显式事务内可用
`SET CONSTRAINTS { ALL | name [, ...] } { DEFERRED | IMMEDIATE }` 覆盖当前事务的
检查时机：`DEFERRED` 让后续 DML 跟踪待检行，`IMMEDIATE` 会在语句结束时立即补检
已积压的行；`ALL` 作用于所有 `DEFERRABLE` 外键以及 `DEFERRABLE` 的
UNIQUE/PRIMARY KEY 约束，按名称指定非 `DEFERRABLE` 约束会明确报错。
延迟唯一约束的积压重复键也由同一入口补检，错误为 `DuplicateKeyError`。
延迟唯一索引不能作为 `ON CONFLICT` 的仲裁者：显式列/约束目标和无目标但
表中只有延迟唯一索引时都会明确报 `NotSupportedError`（与 PostgreSQL 一致）。约束名在本引擎中按全局匹配，同名约束会一并切换。`RESTRICT` 下删除或
更新被引用键时只要还有子行
引用旧键就拒绝；`CASCADE` / `SET NULL` / `SET DEFAULT` 会按依赖顺序递归处理，
并同步维护子表索引。`ON DELETE` / `ON UPDATE` 的 `SET NULL` / `SET DEFAULT`
支持 PostgreSQL 15 风格的 `(col...)` 列级动作：删除时未列出的外键列保持不变；
更新时未列出的列写入新的父键值，列表中的列置 `NULL` 或写回默认值。`MATCH FULL`
下只置空部分列会因部分 `NULL` 失败并回滚。`INSERT` / `UPDATE` 写入不存在的被引用键最终仍抛
`ForeignKeyViolationError`（SQLSTATE `23503`）。
外键定义（含删除/更新动作、`MATCH`、`DEFERRABLE` 标志、`validated` 状态）随目录 JSON 持久化，
事务 undo 会恢复外键字典；支持自引用（同一张表内 `REFERENCES` 自身），自引用未显式
给列时同样取当前表主键，并允许新行直接引用自身。

外键命名空间与 CHECK、索引共享：显式 `CONSTRAINT name` 重名会报错；省略名字时自动生成
`<table>_<cols>_fkey`，冲突时追加 `_2`。`ALTER TABLE ... DROP CONSTRAINT` 可删除外键，
`RENAME CONSTRAINT` 也可重命名外键。已有表添加外键时默认扫描存量行，任一可见行违反
约束则整条 `ALTER TABLE` 失败并回滚，不会留下半成品外键。

`ALTER TABLE ... ADD CONSTRAINT ... FOREIGN KEY ... NOT VALID` 跳过存量行扫描，只立即
约束之后的新写入；目录中的 `validated` 置为 `False`。`ALTER TABLE ... ADD CONSTRAINT
... CHECK (expr) NOT VALID` 同理：存量行暂不校验，新写入仍执行 CHECK。随后
`ALTER TABLE ... VALIDATE CONSTRAINT name` 对全部可见行执行一次只读校验，成功后把
`validated` 置为 `True`；校验失败时约束保持 `NOT VALID`，事务可修正数据后重试。
`CREATE TABLE` 不接受 `NOT VALID`（PostgreSQL 也只允许在 `ALTER TABLE` 上加）。

为避免悬空引用，DDL 还有以下保护：`ADD COLUMN ... REFERENCES` 复用
`ADD CONSTRAINT FOREIGN KEY` 的存量行回填与校验路径，先加列再原子建立外键，任一步
失败整条语句回滚；目标列被本地或其它表的外键引用时，`DROP COLUMN` /
`ALTER COLUMN TYPE` 会拒绝，`DROP COLUMN ... CASCADE` 会一并删除依赖该列的外键、
索引、CHECK 约束与视图（视图的列级依赖来自绑定期收集），`ALTER COLUMN TYPE ... CASCADE` 会删除依赖该列的外键；`DROP TABLE` 默认拒绝被外键引用的表，`DROP TABLE ...
CASCADE` 会一并删除引用它的外键（不删除子表数据）；`TRUNCATE` 默认拒绝被外键引用的表；`TRUNCATE a, b` 在同一个列表中允许一起清空相互依赖的表，但任何未列入列表的引用表仍会被拒绝；`TRUNCATE ... CASCADE` 递归清空直接/间接引用它的子表；
删除支撑外键的唯一索引/唯一约束前，必须先删除外键。`RENAME TO` / `RENAME COLUMN`
会同步更新其它表外键中的 `ref_table` / `ref_columns`，以及本表外键的本地列引用；
列被视图引用时 `RENAME COLUMN` 会拒绝，避免留下悬空视图定义。

`CREATE VIEW` 创建只读视图，视图不物化数据，也不占数据页；每次查询时按目录里保存的
定义重新绑定到 `CteScan` 计划。查询视图会读到基表的最新已提交数据，事务/MVCC 语义与
普通查询一致。视图名和表名共享命名空间；视图可以互相引用，但循环引用会被检测并报错。
视图依赖会随目录持久化：`DROP TABLE` 若有视图引用该表会报错，`DROP VIEW` 若有其他
视图引用该视图也会报错，`ALTER TABLE ... RENAME` 同样会拒绝重命名被视图引用的表，
避免留下悬空定义。`CREATE OR REPLACE VIEW` 成功后会重新计算所有视图的依赖快照，
因此替换视图定义后，旧表可以被删除，新表也会正确阻止删除。需要连带删除依赖对象时
使用 `DROP TABLE ... CASCADE` / `DROP VIEW ... CASCADE`；默认仍是 `RESTRICT`。
视图可以带显式列名清单，例如
`CREATE VIEW v (x, y) AS SELECT a, b FROM t`；列名数量
必须与查询输出一致，且列名不能重复，否则在建视图阶段报错。视图定义也支持非递归 `WITH` 和递归 CTE，例如
`CREATE VIEW v AS WITH x AS (SELECT ...) SELECT * FROM x`；
`WITH ... INSERT/UPDATE/DELETE` 不能作为视图定义。视图不能直接
`INSERT`/`UPDATE`/`DELETE`；对视图执行 DML 会得到“表不存在”类错误。
`CREATE OR REPLACE VIEW` 会先完整绑定新定义，成功后再原子替换旧定义；绑定失败时旧视图
保持不变。`DROP VIEW` 只删除目录定义，不影响基表数据；但若其他视图依赖它，会明确报错，
需要先删除依赖视图。`SHOW VIEWS` 列出视图名和保存的定义文本。

### DML

```sql
INSERT INTO t VALUES (1, 'a', 3), (2, 'b', 4);
INSERT INTO t (id, name) VALUES (1, 'a');
INSERT INTO t DEFAULT VALUES;                              -- 按每列默认值写入一行
INSERT INTO t VALUES (1, 'a') ON CONFLICT DO NOTHING;  -- 唯一键冲突时跳过该行
INSERT INTO t VALUES (1, 'a') ON CONFLICT (id)
  DO UPDATE SET name = 'updated';                      -- 冲突时更新已有行
INSERT INTO t (id, name) SELECT id, name FROM src WHERE age >= 18;
UPDATE t SET age = age + 1 WHERE id = 1 RETURNING id, age;
UPDATE t SET total = t.amount + s.tax FROM s
  WHERE t.id = s.id RETURNING t.id, t.total;  -- 单源表 UPDATE ... FROM
UPDATE t SET age = DEFAULT WHERE id = 1;                  -- 取列当前默认值
DELETE FROM t WHERE age < 0 RETURNING id, name;
DELETE FROM t USING s WHERE t.id = s.id;          -- 单源表 DELETE ... USING
WITH old AS (SELECT id FROM t WHERE age < 0) DELETE FROM t
  WHERE id IN (SELECT id FROM old) RETURNING id;
```

`RETURNING` 支持 `*` 和任意表达式，可带 `AS` 别名；INSERT/UPDATE 在**新行**上求值，
DELETE 在**旧行**上求值。绑定阶段就会检查列是否存在，因此未知列的 `RETURNING`
不会先写入再报错。`ON CONFLICT DO NOTHING` 跳过的行不会出现在返回结果里。
`ON CONFLICT DO UPDATE` 会把冲突行更新为新值，`RETURNING` 返回更新后的行；
不带冲突目标时取第一个命中的唯一索引，带 `(col, ...)` 时要求存在完全匹配的
唯一索引；`ON CONSTRAINT name` 按唯一索引名匹配。`DO UPDATE ... WHERE`
的条件在旧行上求值，条件不成立时不更新该行。赋值表达式可以引用旧行当前列，
也可以用 `excluded.col` 读取待插入行。
`WITH` 后面除 SELECT/INSERT 外也接受 UPDATE/DELETE；CTE 只在当前语句内可见。

`INSERT ... SELECT` 的列数必须与目标列一致（有列清单时按列清单算），绑定阶段就会
检查；来源查询先完整物化再写入，所以 `INSERT INTO t SELECT * FROM t` 不会边读边写
导致无限增长。`WITH ... INSERT ... SELECT` 也支持，CTE 只在这次插入的源查询里可见。
`INSERT ... DEFAULT VALUES` 不接受列清单，按目录里的列默认值组装一行；没有默认值的
可空列为 `NULL`，`NOT NULL` 列缺少默认值时按约束报错。它同样支持 `RETURNING` 和
`ON CONFLICT`。

`UPDATE ... SET col = DEFAULT` 与 `ON CONFLICT DO UPDATE SET col = DEFAULT` 在执行时
读取目录里该列的当前默认值，没有默认值时写入 `NULL`；随后仍会经过 `NOT NULL`、唯一
索引等约束检查。它只影响被赋值的列，不会重写其它列。

`UPDATE ... FROM` 支持把目标表和**一个**基表源表连接起来更新；目标表列可用表名
限定，源表列必须用源表名限定（未限定列名优先解析到目标表）。源表在更新前完整
物化，目标行按 `WHERE` 匹配第一条源行；没有匹配的目标行不更新，同一目标行最多
更新一次。`SET` 表达式和 `WHERE` 可以同时引用两侧列；`RETURNING` 只能在目标表
上求值，并返回更新后的新行。源表不能与目标表同名，也暂不支持源表别名、JOIN、
视图或 CTE 作为源表；这些情况会明确报错。索引与约束维护复用普通 `UPDATE` 的路径。

`DELETE ... USING` 采用同样的单源表连接模型：源表先完整物化，目标行按 `WHERE`
匹配第一条源行，没有匹配则不删除，同一目标行最多删除一次；目标表索引按删除行
逐个维护。`RETURNING` 在目标旧行上求值。源表不能与目标表同名，源表别名、JOIN、
视图/CTE 源表暂不支持。

### 查询

```sql
SELECT [DISTINCT] expr [AS alias], ...
FROM t [alias] [, t2 ...]
  [AS OF SYSTEM TIME LSN n]        -- 事务时间轴：只读历史快照；只允许基表
  [FOR VALID_TIME AS OF '<时间>']  -- 有效时间轴：单点有效区间过滤；两轴可叠加
  [FOR VALID_TIME FROM '<起>' TO '<止>']  -- 有效时间轴：窗口读（左闭右开），多表做 sequenced 对齐
  [FOR VALID_TIME BETWEEN '<起>' AND '<止>']  -- 有效时间轴：闭区间窗口读
  [FOR ALL VALID_TIME]            -- 有效时间轴：不过滤，读全部有效时间历史
  [INNER | LEFT | RIGHT | FULL | CROSS] JOIN t2 ON cond
WHERE cond
GROUP BY expr [, expr...]        -- 列引用或任意标量表达式，同形表达式可直接用于 SELECT
HAVING cond
ORDER BY expr [ASC|DESC] [NULLS FIRST|LAST], ...
LIMIT {n | ALL} [OFFSET m [ROW|ROWS]]  -- n/m 也可以是 $1 这样的参数
OFFSET m [ROW|ROWS]                     -- 可以单独使用
FETCH {FIRST|NEXT} {n | ROW} {ROW|ROWS} {ONLY | WITH TIES}
```

`LIMIT ALL` 等价于不限制行数；`OFFSET m ROWS` 可以单独出现，也可以与
`FETCH FIRST/NEXT ... ROWS` 组合，语义与 `LIMIT n OFFSET m` 一致。
`FETCH FIRST ROW ONLY` 是 `FETCH FIRST 1 ROWS ONLY` 的简写。
`WITH TIES` 在前 n 行之后继续输出与最后一行排序键相同的行；没有 `ORDER BY`
时所有行互为并列，因此会返回偏移之后的所有行。计数仍然受 `OFFSET` 影响。

`AS OF SYSTEM TIME LSN n`、`AS OF SYSTEM TIME '<时间>'` 以及 SQL:2011 的
`FOR SYSTEM_TIME AS OF <目标>` 都是只读历史快照（三者等价）；
时间字面量在绑定阶段映射到"目标时刻及以前最后一次提交"的 LSN（UTC 解释）；
只允许直接作用于基表，视图 / CTE / 派生表数据源、显式事务内使用都会明确报错。
同一查询里的多个 AS OF 数据源必须使用同一个 LSN；索引扫描可作为候选入口，
但必须回堆按目标 LSN 解析版本并复核键，不做索引-only 历史扫描。
`INSERT ... SELECT` / `CREATE TABLE AS SELECT` 等写语句里出现 `AS OF` 也会拒绝。
可读窗口由 `SHOW HISTORY WINDOW` 给出，早于下界或晚于最近提交都报错。

`FOR VALID_TIME AS OF '<时间>'` 是**有效时间**（bitemporal 的有效时间轴），与上面的
事务时间正交：它不改变版本可见性，只是在读到的行上按 `valid_from <= t AND valid_to > t`
（左闭右开 `[valid_from, valid_to)`）再过滤一次。约定表上有 `valid_from` / `valid_to`
两个 `BIGINT` 列（存 epoch 微秒）；列不存在时报 `ColumnNotFoundError`。有效时间谓词由
普通 `Filter` 节点执行，因此可与 `WHERE` / `JOIN` / 别名自由叠加，也支持与
`AS OF SYSTEM TIME` 组成双轴查询（两子句顺序任意，各自生效）。时间字面量规则与事务时间
一致（UTC 解释、允许 `Z` / `+08:00` / 小数秒），但有效时间没有 LSN 概念，目标接受
字符串字面量或 `START_OF_TIME` / `END_OF_TIME` 无界哨兵（可带引号）。
它本质是普通行过滤谓词（而非历史读），所以在 `INSERT ... SELECT` 和
显式事务里也像等价的 `WHERE` 条件一样正常生效，不受事务时间那套"只读 / 单 LSN /
显式事务禁用"的限制。

`FOR VALID_TIME FROM '<起点>' TO '<终点>'` 把查询有效时间扩成左闭右开窗口
`[起点, 终点)`：行的 `[valid_from, valid_to)` 与之相交（即
`valid_from < 终点 AND valid_to > 起点`）才入选；起点必须早于终点，与
`FOR VALID_TIME AS OF` 互斥。它紧贴数据源生成 `Filter`（语义等价于把该表包成
时间过滤后的派生表），因此 `LEFT JOIN` 右表无匹配时左行仍会保留。
当连接两侧都带有效时间子句时，绑定阶段追加 pairwise 重叠条件
`a.valid_from < b.valid_to AND b.valid_from < a.valid_to`：显式 `JOIN` 放进 `ON`、
逗号连接放进 `WHERE`。依据一维区间的 Helly 性质，各表与查询窗口相交加上
链上每一对区间相交，等价于 sequenced 语义要求的公共交非空，避免"两行各自
在窗口内有效、彼此却从未同时有效"的伪匹配；多表链要求整条链两两相交。
这仍是普通谓词 + `Filter` 路径，不改动执行器、索引识别器与页格式。

SQL:2011 的另两种读法也已补齐：`FOR VALID_TIME BETWEEN '<起点>' AND '<终点>'`
把查询窗口扩成闭区间 `[起点, 终点]`，相交条件相应为
`valid_from <= 终点 AND valid_to > 起点`（允许两端相等）；`FOR ALL VALID_TIME`
不生成有效时间谓词，读全部有效时间历史。每个数据源最多给出一个有效时间子句
（`AS OF` / `FROM ... TO` / `BETWEEN ... AND` / `FOR ALL` 四选一），重复给出
明确报错；不同数据源可各自选不同读法，且与 `FOR SYSTEM_TIME AS OF` 正交叠加。
与 Stratum 在 SELECT 侧拒绝同一查询出现两个 `FOR VALID_TIME` 的做法相比，
LumenDB 的子句紧贴数据源、列引用带表限定，因此多表 JOIN 各表可用不同窗口。
窗口端点还可写 `START_OF_TIME` / `END_OF_TIME`（对齐 Stratum 的 `Long/MIN_VALUE`
与 `Long/MAX_VALUE`）：分别编译成 int64 最小 / 最大微秒值，表示无界历史起点与
终点，无需特判即可与有限端点混用，例如
`FOR VALID_TIME FROM START_OF_TIME TO '2026-02-01'`。

集合运算：

```sql
SELECT ... UNION [ALL] SELECT ...
SELECT ... EXCEPT [ALL] SELECT ...
SELECT ... INTERSECT [ALL] SELECT ...
SELECT ... UNION ALL SELECT ... ORDER BY 1 LIMIT 5
```

`UNION` 去重（`NULL` 视为同一行），`UNION ALL` 保留重复；`EXCEPT` / `INTERSECT`
按 DISTINCT 语义去重，`EXCEPT ALL` / `INTERSECT ALL` 按多重集计数保留重复。
`INTERSECT` 的优先级高于 `UNION` / `EXCEPT`，同级从左到右结合；列数必须一致、
类型要兼容，输出列名取第一个 `SELECT`。`ORDER BY` / `LIMIT` / `OFFSET` 作用于
整个集合结果，排序键只支持输出列名或从 1 开始的列序号。

公共表表达式（CTE）：

```sql
WITH adults AS (
  SELECT id, name FROM users WHERE age >= 18
), names AS (
  SELECT id, name FROM adults
)
SELECT * FROM names;

WITH c (user_id, user_name) AS (
  SELECT id, name FROM users
)
SELECT user_id, user_name FROM c;

WITH RECURSIVE c (n) AS (
  SELECT 1
  UNION ALL
  SELECT n + 1 FROM c WHERE n < 5
)
SELECT n FROM c;
```

CTE 按书写顺序绑定：后面的 CTE 和主查询都可以引用前面的 CTE；同名的 CTE 会遮蔽
真实表。`WITH ... INSERT ... SELECT` 同样可用。CTE 支持显式输出列名清单
`WITH c(a, b) AS (...)`，列数必须与查询一致、列名不能重复；递归 CTE 也支持该清单。
`WITH RECURSIVE` 支持 `seed UNION [ALL] recursive` 两部分定义：`UNION ALL` 保留重复，
`UNION` 去重；递归项引用自身时读取上一轮工作表中的行，直到没有新行；超过 10000 轮
会明确报错。不支持把递归 CTE 放在 `WITH ... INSERT/UPDATE/DELETE` 之后。

聚合：`COUNT(*)`、`COUNT(expr)`、`SUM`、`AVG`、`MIN`、`MAX`，参数可以是任意表达式；支持 `COUNT(DISTINCT x)` / `SUM(DISTINCT x)` / `AVG(DISTINCT x)`。

统计聚合（对齐 Stratum `src/stratum/sql.clj` 的 `agg-functions`）：
`VARIANCE` / `VAR_SAMP`（样本方差，n−1，n<2 返回 `NULL`）、`VAR_POP`（总体方差，n，n=0 返回 `NULL`）、
`STDDEV` / `STDDEV_SAMP` / `STDDEV_POP`（对应标准差，Welford 在线算法）、
`MEDIAN`（连续插值中位数）、`PERCENTILE_CONT(p, x)`（R-7 线性插值分位）与
`PERCENTILE_DISC(p, x)`（离散分位）。分位参数 `p` 在前、数值列在后，须为 0 到 1 的数值；
`NULL` 值与空组按 SQL 惯例忽略 / 返回 `NULL`。单参数统计聚合支持 `DISTINCT`，
双参数统计聚合（`PERCENTILE_*` / `CORR` / `APPROX_QUANTILE`）不支持 `DISTINCT`；
所有统计聚合都支持 `GROUP BY`、`HAVING` 与标量位置，与 `FOR VALID_TIME` 可叠加。

另有 `CORR(y, x)`（Welford 在线协方差计算的 Pearson 相关系数，样本不足或方差为 0 返回 `NULL`）
与 `APPROX_QUANTILE(x, p)`（数值列在前、分位在后；当前用精确的 R-7 分位实现，误差为 0）。
两者同样支持 `FILTER (WHERE ...)`、`GROUP BY` 与 `HAVING`。

聚合过滤：`expr FILTER (WHERE cond)` 可用于任一聚合函数（标准 SQL，Stratum 亦支持），
仅把满足 `cond` 的行交给该聚合；`cond` 必须是布尔表达式、不能包含聚合或窗口函数，
三值逻辑下 `NULL` / `FALSE` 均视为未通过。同一查询里的多个聚合可各带不同 `FILTER`。

表达式：`+ - * / %`、`||`（字符串拼接，`NULL` 传染）、`= <> < <= > >=`、`AND OR NOT`、`IS NULL`、`IS [NOT] TRUE / FALSE / UNKNOWN`、`IS [NOT] DISTINCT FROM`、`IN (...)`、`BETWEEN a AND b`、`LIKE` / `ILIKE`（`%` / `_`，支持 `ESCAPE 'c'` 指定单字符转义；`ILIKE` 大小写不敏感）、`CAST(x AS type)`、括号、标量函数与 Allen 区间谓词。

标量函数（任一参数为 `NULL` 时返回 `NULL`，越界或定义域错误报 `TypeMismatchError`）：

- 数学：`ABS`、`SQRT`、`LOG`（自然对数）、`LOG10`、`EXP`、`FLOOR`、`CEIL` / `CEILING`、`SIGN`、`ROUND(x[, d])`（四舍五入，半入）、`MOD(a, b)`（结果符号随被除数）、`POWER(a, b)`。
- 字符串：`LENGTH`、`UPPER`、`LOWER`、`SUBSTR` / `SUBSTRING(s, start[, length])`（1 基索引，负 `start` 从末尾计）、`REPLACE(s, old, new)`、`TRIM(s)`、`CONCAT(a, b, ...)`（至少 2 个参数，按 `||` 的规则传播 `NULL`）。
- NULL 处理：`COALESCE(...)`、`NULLIF(a, b)`（相等返回 `NULL`）、`GREATEST(...)` / `LEAST(...)`（至少 2 个数值参数，忽略 `NULL`）。
- 日期/时间：时间参数为 UTC 微秒整数（与 `FOR VALID_TIME` 一致）或 ISO-8601 字符串，结果为微秒整数；对齐 Stratum 的 `DATE_TRUNC(unit, ts)`、`DATE_ADD(unit, n, ts)`、`DATE_DIFF(unit, ts1, ts2)`、`EXTRACT(field FROM ts)` / `EXTRACT(field, ts)`（返回 `ts1 - ts2`，固定单位可为小数）。单位支持 `microsecond`/`millisecond`/`second`/`minute`/`hour`/`day`/`week`（周一为周起点）与 `month`/`quarter`/`year`/`decade`/`century`/`millennium`（`century` 从 01 年起）；`DATE_ADD` calendar 单位按月末夹日。EXTRACT 另支持 `DOW`（周日=0）、`ISODOW`（周一=1）、`WEEK`、`QUARTER`、`DECADE`、`CENTURY`、`MILLENNIUM`、`EPOCH`、`NANOSECOND`。

表函数 `FROM read_csv('file.csv')`（对齐 Stratum）把 UTF-8 CSV 作为只读数据源：
首行为列名（统一小写，不得重复），空单元格为 `NULL`，按列推断 `INT` / `FLOAT` /
`TEXT`（全整型→INT，全数值→FLOAT，否则 TEXT）；支持表别名、列别名列表、
WHERE / GROUP BY / ORDER BY / JOIN 及 `FOR VALID_TIME` 等子句，`AS OF SYSTEM TIME`
不适用（外部文件无版本历史）。路径为绝对路径或相对当前工作目录，列数不齐报
`BinderError`。

Allen 区间谓词统一取 4 个数值参数 `(a_from, a_to, b_from, b_to)`，表示两个半开区间
`[a_from, a_to)` 与 `[b_from, b_to)`；任一参数为 `NULL` 时返回 `NULL`（三值逻辑）。
对齐 Stratum 的 4-arg 形式：`OVERLAPS`（`af < bt AND bf < at`）、
`EQUALS_PERIOD`（`af = bf AND at = bt`）、`CONTAINS_PERIOD`（`af <= bf AND at >= bt`）、
`PRECEDES`（`at <= bf`）、`STRICTLY_PRECEDES`（`at < bf`）、
`IMMEDIATELY_PRECEDES`（`at = bf`）、`SUCCEEDS`（`af >= bt`）、
`STRICTLY_SUCCEEDS`（`af > bt`）、`IMMEDIATELY_SUCCEEDS`（`af = bt`）、
`MEETS`（`at = bf`，`IMMEDIATELY_PRECEDES` 的别名）。可直接用于任意数值区间列，
包括 `valid_from` / `valid_to` 与 `FOR VALID_TIME` 组合使用。

`IS [NOT] TRUE / FALSE / UNKNOWN` 与 `= TRUE` 的关键差别是**永不返回 `NULL`**：
操作数为 `NULL` 时 `NULL IS TRUE` 与 `NULL IS FALSE` 都是 `FALSE`，
`NULL IS UNKNOWN` 是 `TRUE`。操作数必须是布尔表达式（`5 IS TRUE` 报
`TypeMismatchError`，不是"非零为真"）。这三个形式把三值谓词压成确定的二值，
因此可以作为差分 oracle 的参照形式——`WHERE p` 与 `WHERE (p) IS TRUE` 必须选出
同一批行，但走的是不同的求值契约。

`LIKE ... ESCAPE 'c'` 用单个字符作为转义符，可把 `%`、`_` 或转义符本身当作普通
字符匹配；转义符为空、长度不是 1，或模式以转义符结尾时会明确报错。没有 `ESCAPE`
时保持原行为，`\` 不是默认转义符。

`ILIKE` / `NOT ILIKE` 是大小写不敏感版本，同样支持 `ESCAPE`。因大小写不敏感，
即使列上有索引也不走 `LIKE` 前缀范围扫描，始终由 Filter 复核。

条件表达式（两种形式都支持）：

```sql
CASE WHEN cond THEN value [WHEN cond THEN value ...] [ELSE value] END
CASE expr WHEN value THEN result [...] [ELSE result] END
```

分支的返回类型必须一致（数值之间会自动提升为 `FLOAT`），否则绑定阶段报
`TypeMismatchError`；`NULL` 字面量作为 `unknown` 类型会被其它分支吸收，
所以 `CASE WHEN ... THEN NULL ELSE 1 END` 的类型是 `INT`。`CASE` 可以出现在聚合参数里，`SUM(CASE WHEN ... THEN 1 ELSE 0 END)`
就是常见的条件计数写法。

子查询：标量子查询、`IN (SELECT ...)`、`EXISTS (SELECT ...)`。
`IN` 子查询必须返回一列，且列类型与左侧操作数兼容（否则在绑定阶段报错，
不会静默返回空结果）。子查询可以引用外层查询的列（相关子查询）：绑定阶段
外层 schema 由近到远参与列解析，执行阶段外层行沿 `EvalContext.parent` 链
挂载，支持多层嵌套；每一行外层数据会独立执行一次子查询，当前不做去相关
重写。

FROM 也支持派生表：`SELECT * FROM (SELECT ...) AS x`，以及 JOIN 左右两侧的
派生表。派生表必须有别名，输出列按别名限定；它按非 LATERAL 语义只能引用
外层查询的列，不能引用同一 FROM 列表里的兄弟数据源。别名后可跟列别名列表
`AS x(a, b)`，别名数量必须覆盖全部输出列且不能重复；普通表别名同样支持
`AS t(a, b)`。派生表内部也支持 `WITH ... SELECT`，CTE 作用域只在该派生表内。

窗口函数：`ROW_NUMBER` / `RANK` / `DENSE_RANK` / `NTILE` / `LAG` / `LEAD` /
`FIRST_VALUE` / `LAST_VALUE`，以及 `COUNT` / `SUM` / `AVG` / `MIN` / `MAX`
带 `OVER` 子句时按窗口聚合求值：

```sql
SELECT id, g, v,
       ROW_NUMBER() OVER (ORDER BY v) AS rn,
       SUM(v) OVER (PARTITION BY g ORDER BY v) AS running,
       LAG(v, 1, -1) OVER (ORDER BY v) AS prev
FROM t
```

`OVER (PARTITION BY ... ORDER BY ...)`：分区键先比、排序键后比，相同 `OVER`
子句的多个调用共享一趟计算。窗口调用只能出现在 SELECT 列表与最外层
`ORDER BY`；`WHERE` / `GROUP BY` / `HAVING`、窗口自身的参数与 `PARTITION BY`
/`ORDER BY` 内部、以及聚合的参数里都不允许（报"窗口函数不能出现在这里"）。
显式帧 `ROWS|RANGE <bound>` 或 `ROWS|RANGE BETWEEN <bound> AND <bound>` 已支持，
`<bound>` 为 `UNBOUNDED PRECEDING` / `UNBOUNDED FOLLOWING` / `CURRENT ROW` /
`<n> PRECEDING` / `<n> FOLLOWING`；聚合窗口与 `FIRST_VALUE` / `LAST_VALUE`
按帧切片求值，空帧返回 `NULL`（`COUNT` 为 0），排序与导航函数忽略帧。
`RANGE` 帧按 `ORDER BY` 列的值划帧，要求恰好一个 `ORDER BY` 列；数值偏移
`<n> PRECEDING/FOLLOWING` 仅支持数值排序列，NULL 按 `NULLS FIRST/LAST` 落在
区间无穷端并与 NULL 并列行同帧。未写帧子句时按 SQL 默认帧
`RANGE UNBOUNDED PRECEDING TO CURRENT ROW` 求值：没有 `ORDER BY` 时整段
互为并列（`COUNT(*) OVER ()` 每行都是总行数），有 `ORDER BY` 时并列行看到
同一个累计值。`RANK` 并列跳号、`DENSE_RANK` 不跳；`NTILE(n)` 把每段按尽可能
均匀切成 n 组；`LAG` / `LEAD` 越界时返回第三个参数（缺省 NULL），偏移量
必须是整数字面量且非负。`EXPLAIN` 里窗口节点显示 `Window (...)` 与趟数。

命名窗口：`SELECT ... FROM t WINDOW w AS (...), w2 AS (...)` 可把 `OVER`
定义命名，再用 `OVER w` 或 `OVER (w ...)` 引用。WINDOW 子句位于 `WHERE`
/ `GROUP BY` / `HAVING` 之后、`ORDER BY` 之前；名字大小写不敏感。

```sql
SELECT id,
       ROW_NUMBER() OVER w AS rn,
       SUM(v) OVER (w ORDER BY v) AS running
FROM t
WINDOW w AS (PARTITION BY g)
ORDER BY rn
```

`OVER (w ...)` 以 `w` 为基础窗口：本层写了 `PARTITION BY` 或 `ORDER BY`
就覆盖基础窗口的对应子句，没写则继承。命名窗口可链式继承另一个命名窗口
（`w2 AS (w ORDER BY v)`）。绑定阶段把引用展开成完整 spec，因此 `OVER w`
与其等价的内联 `OVER (PARTITION BY ... ORDER BY ...)` 落到同一趟、结果完全
相同。引用未定义的名字、窗口间形成环、或重复定义同名窗口都会报错。
每个 SELECT（含子查询 / CTE / 视图）的命名窗口表相互独立，不互相污染。

### 参数占位符

```sql
SELECT * FROM t WHERE id = $1;
INSERT INTO t VALUES ($1, $2);
SELECT * FROM t ORDER BY id LIMIT $1;
```

- 走 PostgreSQL **扩展查询协议**（`Parse` / `Bind` / `Describe` / `Execute`）时，
  客户端在 `Bind` 里给参数赋值；文本格式和二进制格式（INT2/INT4/INT8/FLOAT4/FLOAT8/BOOL/TEXT/VARCHAR）
  都支持。
- 客户端没声明类型（OID 0）时按字面量推断（整数 → `INT`，小数 → `FLOAT`，其余 → `TEXT`）。
- 参数在**绑定阶段折成字面量**，所以执行计划里不存在"参数数组"；这也意味着
  没有计划缓存（每次 Bind 都重新绑定）。
- **简单查询（`Q`）里写 `$1` 会报 `42P02 undefined_parameter`**，因为简单查询没有
  带参数值的通道。这不是遗漏，是协议本身的区别。

### 事务与运维

```sql
BEGIN;  START TRANSACTION;
COMMIT; ROLLBACK;
SAVEPOINT name;
ROLLBACK TO [SAVEPOINT] name;  -- 撤销到保存点，事务继续
RELEASE [SAVEPOINT] name;       -- 释放保存点及其之后建立的保存点
EXPLAIN <query>;          -- 计划树每行带 rows≈ / cpu≈ / confidence 估算
EXPLAIN ANALYZE <query>;  -- 真正执行，计划树每行带 actual time / rows / loops
EXPLAIN ROBUST <query>;   -- PAR²QO 式选择率不确定性敏感性画像（只读，不执行）：
                          -- 在 0.25/0.5/1/2/4 五个选择率扰动点重绑查询，输出
                          -- 估计代价/计划形状/索引路径与最大代价遗憾比
                          -- （>1.5 判"敏感"）；不能与 ANALYZE 同用
                          -- 输出末尾附「计划质量告警」：估计行数与实际偏差 >10×
                          -- 的节点告警（SWatcher+/QPR-detection 式反馈闭环），
                          -- 按深度溯源把最深的超阈值节点标为【误差源头】、
                           -- 其余标为（上游级联），给出 ANALYZE /
                           -- SHOW INDEX/CLUSTER SUGGESTIONS 下一步
                           -- 另附「子计划次序翻转」告警（PLANSIEVE）：兄弟
                           -- 子计划估计与实际行数大小次序相反且两侧均拉开
                           -- ≥2× 时提示构建侧/访问路径可能次优
                           -- 计划行附 cal× 相对算子校准（Hybrid Cost
                           -- Modeling）：EXPLAIN ANALYZE 按实测耗时 EMA
                           -- 校准每类算子的 ms/cost
                          -- 同时把 Filter 节点的实际选择率记入查询反馈模型
                          -- （Bespoke-Card 式）：优化器估计谓词选择率时优先用
                          -- 观测值，ANALYZE 的均匀假设只做 fallback；
                          -- 并把 INNER 等值连接真实行数记入 SHOW JOIN FEEDBACK
SHOW TABLES [AT CATALOG VERSION n | AT TIME 'ISO-8601'];
SHOW VIEWS  [AT CATALOG VERSION n | AT TIME 'ISO-8601'];
                         -- 列出表/视图；带版本或时间时读历史目录，不读旧数据页
SHOW CATALOG VERSIONS [LIMIT n | LIMIT ALL];
                         -- 目录版本链：版本、表名、视图名、对象数、该版目录链的
                         -- pages/bytes、创建时间；只读
                         -- 最新在前；LIMIT 只解码前 n 版，0 返回空
                         -- 不带 LIMIT 只给最近 100 版（tag 写 “100 of 300” 并给
                         -- notice）；LIMIT ALL 才要整窗——每行都要解压那一版
                         -- 目录，代价是版本数×表数
                         -- 窗口本身只保留最近 1000 个版本，更老的已裁剪回收
SHOW CATALOG DIFF BETWEEN <a> AND <b> [AS MIGRATION];
                         -- 两版 schema 的差异：object_kind / object_name /
                         -- change(added|removed|changed) / detail；HEAD 表示当前版
                         -- 只比 DDL 形状：ANALYZE / TRUNCATE / REINDEX 改写的
                         -- 页号与统计不算差异；版本必须在可读窗口内（否则报错）
                         -- AS MIGRATION：改为输出可执行的迁移语句（单列 statement），
                         -- 按**跨表依赖**排七段：
                         --   删视图 → 删外键（依赖者先走）→ 删 CHECK/索引/唯一约束
                         --   → 改列（删/加/改类型/非空/默认）→ 删表（子表先删）
                         --   → 建表 + 建索引 → 加约束（外键最后，被依赖者先到）
                         --   → 重建视图
                         -- 只生成解析器支持的 DDL 形态；做不到的输出
                         -- “-- 需要人工处理：...” 注释，需要复核的输出
                         -- “-- 需要人工确认：...” 注释（语句已生成）
                         -- **只搬 schema，不搬数据**：脚本里没有一条 DML。删表/删列
                         -- 会丢数据，需要自己先导出；列/表改名会被识别成“删 + 加”，
                         -- 此时额外输出一条 “-- 需要人工确认” 提示改用 RENAME。
SHOW COMMIT LOG [BETWEEN '<开始>' AND '<结束>'] [LIMIT n];
                         -- xid / commit_lsn / commit_time；BETWEEN 按提交
                         -- 时刻过滤（两端都含），先筛再取最近 n 条
                         -- 跨 checkpoint 的持久提交账本；只读
                         -- LIMIT 0 返回空；只保留最近 commit_ledger_max_entries 条
SHOW STORAGE [FROM table];
                         -- 文件级空间账（metric/value）：page_size、page_count、
                         -- free_pages、overflow_pages、tail_free_pages、
                         -- reclaimable_bytes、highest_live_page；
                         -- catalog_pages/catalog_bytes 是当前目录链，
                         -- catalog_versions 是可见版本数，
                         -- catalog_history_pages/catalog_history_bytes 是各版本
                         -- 目录链合计（目录版本历史也占页，这是文件不缩的另一半
                         -- 原因，想省空间就调小 --catalog-history-limit，或给
                         -- --catalog-history-bytes 一个页预算让窗口自动收窄）；
                         -- catalog_history_limit/catalog_history_floor_version/
                         -- catalog_history_budget_pages 是生效上限、还能按版本读
                         -- 的最老一版（水位）和页预算（0 = 未设）；
                         -- 带表时给 heap_pages/heap_bytes、每个索引的页数，以及
                         -- free_below_heap_pages（堆首页下方空闲页数，判断
                         -- VACUUM FULL 搬不搬得动的前提）；只读
SHOW HISTORY WINDOW;
                         -- checkpoint_lsn / floor_lsn / latest_commit_lsn / commits
                         -- AS OF 可读 [max(结构下界, 账本最老 LSN), latest_commit_lsn]；只读
SHOW COLUMNS FROM table [AT CATALOG VERSION n | AT TIME 'ISO-8601'];
                         -- 列名/类型/可空/主键/默认值；带版本或时间时读历史 schema
                         -- 版本已在水位以下时报“已被裁剪”，并给出当前窗口与
                         -- 调大 --catalog-history-limit/bytes 的建议
SHOW STATISTICS [FROM table] [AT CATALOG VERSION n | AT TIME '...'];
                         -- 表/列/行数/n_distinct/null_frac/min/max/桶数/sample_rows；只读
                         -- sample_rows=0 表示全量统计，>0 表示抽样统计
                         -- AT 读取该目录版本的列统计，不代表旧数据页当前内容
SHOW COLUMN PAIR STATISTICS [FOR table];
                         -- Metis 式列对联合 NDV 只读视图：全量 ANALYZE
                         -- 采集的 workload 热列对 pair_ndv + 相关因子
                         -- corr=ndv_a·ndv_b/ndv(a,b) + 强相关/相关/独立
                         -- 判定；抽样 ANALYZE 不留列对统计
SHOW QUERY FEEDBACK [FOR table];
                          -- Bespoke-Card 式 EMA 选择率反馈的只读观测视图
                          -- （table/column/op/value_bucket/selectivity）；
                          -- 数值列按 ANALYZE 值域分 64 桶（同桶邻近常量
                          -- 共享观测，越界夹边界桶），等值保留 None 兼容键；
                          -- EXPLAIN ANALYZE 写入，ANALYZE 保留，
                          -- TRUNCATE/CLUSTER 等表大改清空
SHOW NDV CALIBRATION [FOR table];
                          -- AdaNDV 式 NDV 乘性校正因子只读视图（table/
                          -- column/factor/observations）：EXPLAIN ANALYZE
                          -- 执行无过滤单列 GROUP BY 时以精确输出行数作真值，
                          -- EMA 记 实际/估计；抽样 ANALYZE 与零成本 NDV
                          -- 刷新按因子缩放，全量 ANALYZE 真值不受影响；只读
SHOW JOIN FEEDBACK [FOR table];
                          -- ISOMER 式等值连接基数反馈只读视图（join_keys/
                          -- factor/observations）：EXPLAIN ANALYZE 对 INNER
                          -- 哈希连接按规范化连接键集合 EMA 记 实际/估计；
                          -- 别名还原到基表名，后续 EXPLAIN 用该因子纠正
                           -- 列间相关与数据偏斜；只读
 SHOW COST CALIBRATION [FOR op];
                           -- Hybrid Cost Modeling 式算子延迟校准只读视图
                           -- （operator/ms_per_cost/observations/
                           -- relative_factor）：EXPLAIN ANALYZE 按实测耗时
                           -- 与估计代价 EMA 校准每类算子的系数
 SHOW PLAN HISTORY;
                           -- Presto HBO 式参数敏感执行历史只读视图
                           -- （template/nodes/samples）：EXPLAIN ANALYZE
                           -- 按查询模板+统计版本+参数桶记算子真实行数，
                           -- 同桶后续 EXPLAIN 用历史基数覆盖估计（TTL 1800s）
 FLUSH [QUERY] FEEDBACK;
                           -- 把内存查询反馈快照（选择率/NDV/连接/算子
                           -- 代价校准）写入目录持久化，重开数据库后继续
                           -- 生效；空反馈不写目录，旧目录向前兼容
SHOW TUNING HISTORY;
                          -- 代价门控调优决策的只读审计日志（有界 100 条）：
                          -- 每次 TUNE INDEXES ... VERIFY 的前后估计代价、
                          -- 保留/回滚结论与具体建/删/回滚项
SHOW WORKLOAD DRIFT USING '<baseline>' [FOR table];
                          -- 负载漂移检测（PACMMOD 2026 式）：基线 workload
                          -- JSONL 与当前执行窗口均归约为 SQL 模板（字面量
                          -- 归一化为 ?），输出 JSD/L1、新增/消失模板数与
                          -- 稳定/轻度漂移/显著漂移判定；FOR table 只比较
                          -- 引用该表的语句；只读
SHOW INDEX BENEFIT [FOR table] USING '<workload>';
                          -- what-if 索引净收益评估（AutoIndexer/Anytime 式）：
                          -- 对候选索引逐个在绑定器里模拟虚拟索引（不建 B+ 树）
                          -- 计算同一只读 workload 的估计代价下降 read_gain，
                          -- 扣掉 churn × 列数 × INDEX_WRITE_UNIT_COST 写惩罚；
                          -- 输出 before_cost/after_cost/read_gain/write_penalty/
                          -- net_benefit/verdict，净收益 > 0 才建议建；只读
SHOW INDEX SUGGESTIONS [FOR table];
                         -- workload 反馈驱动的索引建议（AIM/AutoIndexer 式）：
                         -- 执行期累计每表每列被等值/范围/IN 谓词命中的次数
                         -- （等值含 JOIN ON 连接列——连接列建索引收益大），
                         -- 对高频谓词列 + 尚无单列索引的列给出 CREATE INDEX。
                          -- 分值 = eq×3 + range×2 + in×1，降序输出；附估计索引
                          -- 条目数；表更新 churn > 行数 10% 时建议附写放大警告；
                          -- 另统计同 Scan 的「等值共现」与「等值前缀 + 范围
                          -- 后缀」共现（≥3 次），给出有序复合索引建议
                          -- （[eq...] + [range]，匹配绑定器复合前缀范围访问）；
                          -- 只读
SHOW CLUSTER SUGGESTIONS [FOR table];
                         -- 聚集度反馈驱动（workload-aware reclustering 式）：
                         -- 对谓词高频命中的数值列检查页级 zone map 聚集度
                         -- （范围谓词命中，或等值高频命中 eq ≥ 3——连接键/
                         -- 点查列，连接键散落时按连接键聚集两侧受益），
                         -- 页内 zone 平均宽度 / 全表值域跨度 > 0.5 → 行散落，
                         -- 建议 CLUSTER table (col) 重排；只读
SHOW UNUSED INDEXES [FOR table];
                         -- 索引使用反馈驱动（AutoIndexer 式的"删"另一半）：
                         -- 执行期累计每索引被 IndexScan 命中的次数（idx_scan），
                         -- ANALYZE 时清零窗口；从未命中的非约束/非唯一索引
                         -- 建议 DROP（索引只写不读是纯写放大）；约束/唯一索引
                          -- 不建议；统计窗口未开的表不报；只读
SHOW INDEX WRITE COST [FOR table];
                          -- 索引写放大账本（Oracle Automatic Indexing 式）：
                          -- 逐次累计 INSERT/UPDATE 路径上的真实索引维护次数
                          -- idx_write，与 idx_scan 读命中并列，给出
                          -- 只写不读/读写均衡/只读/窗口内未动判定；与
                          -- idx_scan 同 ANALYZE 窗口清零；只读
SHOW PLAN REGRESSIONS [FOR table];
                         -- 查询计划回归检测（QPR-detection 式）：
                         -- EXPLAIN ANALYZE 每次执行按计划形状（节点类型+表名
                         -- 的结构签名）记样本；同一查询最新执行 > 历史中位数
                         -- 2×（历史 ≥3 样本）时报回归——数据增长、统计过期、
                         -- 索引被删都以"同一查询变慢"暴露；每条回归附诊断
                         -- （统计过期/未采集 → 建议 ANALYZE；其它 → 复查索引/
                         -- 聚集建议）；只读
CAPTURE WORKLOAD TO '<path>' [HOLDOUT '<test_path>' [BY TEMPLATE]];
                         -- workload capture（索引顾问 A/B 评估方法论，VLDB 2024
                         -- advisor benchmark 范式）：执行期记录真实查询/DML
                         -- 语句文本（有界 1000 条，SHOW/EXPLAIN/事务控制噪声
                         -- 不进），落盘成 JSONL 后清空日志；HOLDOUT 按语句
                          -- 文本 SHA-256 确定性 70/30 划出训练/留出集，
                          -- 留出集可用于 TUNE VERIFY / REPLAY 的未见语句评估；
                          -- BY TEMPLATE 按字面量归一化的 SQL 模板哈希划分，
                          -- 同形状不同字面量不会跨集泄漏，评估未见查询形状
REPLAY WORKLOAD FROM '<path>' [REPORT '<out>'] [BASELINE '<baseline>'];
                         -- 重放 workload 文件：逐条执行、每条计时，失败不
                         -- 中断（状态列报 ok/error）——调优前后 A/B 对比靠
                         -- 同一批语句、同一数据快照，只差物理设计；
                         -- REPORT 落盘逐条耗时 JSONL（可作下一次 BASELINE）；
                         -- BASELINE 逐条比对 SQL/状态与耗时，输出 before_ms/
                         -- after_ms/speedup（1.2× 且 ≥0.05ms 判改善/回归）
TUNE INDEXES [FOR table] [VERIFY '<workload>' [BUDGET n [TOLERANCE ε]] [STRICT DRIFT] [REPORT '<out>']];
                          -- 把 SHOW INDEX SUGGESTIONS 的建议真正落成索引
                         -- （AutoIndexer 式自动索引落地）：先过不确定性门槛
                         -- （UTune 式——统计未采集或已过期时收益估计不可靠，跳过
                         -- 并提示先 ANALYZE）；然后分值 ≥ 3 且写放大可控（churn
                         -- ≤ 行数 10%）的建议真的建索引；已有索引的列不动；建完
                         -- 清空该表 workload 统计（信号已消费，避免重复建）；同时
                         -- 削掉统计窗口内从未命中的非约束索引（删索引的另一半，
                          -- 唯一/约束索引不动，本轮刚建的不删）；事务内拒绝
                           -- VERIFY：用只读 SELECT workload 做确定性代价 A/B
                           -- （Σ plan.estimated.total），退化 >5% 则回滚本次
                           -- 全部非约束索引变更（并还原被消费的 workload 信号）；
                           -- BUDGET n：Anytime/AutoIndexer 式贪心 what-if 子集
                           -- 选择，至多选 n 个边际估计代价下降为正的候选落地，
                           -- 避免"全量建议一把梭"带来的写放大；TOLERANCE ε
                            -- （Esc, VLDB 2025）：边际收益 ≤ ε×首轮收益时早停
                            -- 并在 notice 报告，ε=0 跑满预算；REPORT 落盘逐条
                            -- 前后代价；STRICT DRIFT：VERIFY 的 SELECT 模板分布
                            -- 与当前执行窗口 JSD ≥ 0.30 时拒绝调优（默认仅 notice
                            -- 提醒，UTune / workload-drift 不确定性门控）；
                            -- 前缀支配剪枝：已选复合索引覆盖的前缀候选自动剔除
                            -- 并在 notice 报告（复合索引支持最左前缀等值查找）
TUNE CLUSTER [FOR table];
                          -- 把聚集建议落成 CLUSTER 重排（同上，事务内拒绝）
TUNE REGRESSIONS [FOR table];
                          -- 回归诊断驱动的统计自愈（QPR-detection 闭环）：
                          -- 对 SHOW PLAN REGRESSIONS 中"统计未采集/过期 →
                          -- 建议 ANALYZE"的受影响表直接重采统计，并清掉在
                          -- 旧统计下采集的慢样本防重复报警；其它归因（数据
                          -- 增长/索引变化）只列"需人工复查"不盲目重采；
                          -- FOR table 按计划指纹真实表名精确过滤；事务内拒绝
TUNE STATISTICS [FOR table] [INVALIDATE FEEDBACK];
                          -- 把"统计未采集/过期"诊断落成 ANALYZE：按与
                          -- TUNE INDEXES 同一新鲜度门槛（churn ≥ max(50,
                          -- 10%×stats_rows)）只重采过期表，新鲜表跳过；
                          -- 全量重采顺带刷新 pair_ndv 列对统计；事务内拒绝
                          -- INVALIDATE FEEDBACK：重采后清空目标表的 EMA
                          -- 查询反馈（分布大变时旧观测不再可信）
CHECKPOINT [SHRINK];     -- 推进 checkpoint_lsn 并回收旧 WAL 段；配置了
                         -- --catalog-history-bytes 时顺手按预算裁剪目录历史，
                         -- notice 报“保留 N 版、回收 M 页、水位 F”
                         -- SHRINK：再把尾部空闲页还给文件系统（不关库也能缩），
                         -- 只能在自动提交下用；没有可回收页时 notice 说明原因
ANALYZE [TABLE] table [SAMPLE n];
                         -- 扫描可见行；SAMPLE n 只保留 n 行做列统计（近似），
                         -- 行数仍精确；不写 SAMPLE 时全量统计。数值列直方图
                         -- 另记每桶四分位点放宽桶内均匀假设（TKHist 式）；
                         -- 抽样时
                         -- n_distinct 用 Haas–Stokes 估计量外推回全表
                         -- （样本全不重复 → 判为唯一列；否则按
                         -- n*d/(n-f1+f1*n/N) 折算），不是直接数样本里的
                         -- 不同值
REINDEX [TABLE] table;   -- 按堆表当前内容重建该表所有索引
VACUUM [FULL] [table] [RETAIN LSN n | RETAIN TIME '<时间>' |
       RETAIN INTERVAL '<时长>'] [PAGES n] [SHRINK];
                         -- 回收死版本；RETAIN 强制保 RID 的在线回收，额外保留
                         -- 目标点仍可见的版本，并把结构下界停在目标点；
                         -- RETAIN TIME 用提交账本把时间解析成 LSN（UTC 解释，
                         -- 与 AS OF SYSTEM TIME 的时间语义一致）；
                         -- RETAIN INTERVAL '24h'：保留“现在 - 时长”起的整段
                         -- 窗口（区间判据，窗口内插入又删除的行也会留下），
                         -- 时长支持 90s / 30 minutes / 24h / 7 days；
                         -- 目标必须落在当前历史窗口内。不带表名处理所有表
                         -- FULL：把可见行搬进一条由空闲表低页拼成的新堆链并
                         -- 重建索引（RID 整体更换）。普通 VACUUM 原地重排、
                         -- 页号不变，中间空洞只能等复用；FULL 才把洞真正吃
                         -- 回去。低位空闲页不够时退化成原地重排，绝不把已经
                         -- 靠前的表顶到高位。与 RETAIN 互斥
                         -- SHRINK：提交后 checkpoint、把压在文件尾的目录链
                         -- 搬到低页并截掉尾页（不关库也能缩文件）；只能在
                         -- 自动提交下用，还有别的未提交事务时保守跳过
                         -- 典型用法：VACUUM FULL big_table SHRINK
                          -- PAGES n：按页增量回收，一次只收 n 页里的死版本。
                          -- 只做 tombstone + compact：不复位页、不重建索引。
                          -- 死根连索引项一起摘除，空槽由后续 INSERT 复用；
                          -- 活行 RID 不变，因此可以和并发的只读快照共存（判据是
                         -- “对所有活跃事务都不可见”）。下一窗起点记在
                         -- TableDef.vacuum_cursor_page 里；窗口还有余量就
                         -- 绕回根页接着扫，所以 `PAGES 64` 在 3 页的表上
                         -- 一次就收干净，不必再来一轮。
                         -- 必须指定表名，且与 FULL / SHRINK / RETAIN 互斥。
                         -- 典型用法：VACUUM big_table PAGES 64
VACUUM CATALOG [TO n] [SHRINK];
                         -- 立刻按页预算裁剪目录版本历史：TO n 指定目标页数，
                         -- 省略则用 --catalog-history-bytes 配的预算。只收不放，
                         -- 目标比现有窗口大时原地返回；至少留一版。当前 schema
                         -- 不受影响，版本号也不变（只重写当前版本链头的水位）
                         -- SHRINK：裁剪提交后 checkpoint、把目录链搬到低页并
                         -- 截掉尾页——不关库也能把文件缩下去
                         -- 只能在自动提交下用
TRUNCATE [TABLE] table [, ...] [CASCADE | RESTRICT];
                         -- 清空一到多张表（复用最低旧堆页作空根，其余页
                         -- 提交后回收）；RESTRICT 要求
                         -- 所有引用目标表的子表同时出现在列表中，CASCADE 自动递归清空
```

## 物化视图

`CREATE MATERIALIZED VIEW name AS SELECT …` 会创建一张真实的物理表并维护它，
`SELECT` 直接读表；`DROP MATERIALIZED VIEW [IF EXISTS] name` 删除表与维护注册。

- 维护路由（对应 semiring IVM 的二分）：无自连接/聚合/DISTINCT/GROUP BY/
  HAVING/LIMIT/窗口/子查询/CTE 的合取视图对 `INSERT VALUES` 走增量 delta；
  其余形状（以及 UPDATE/DELETE/MERGE/INSERT SELECT/ON CONFLICT DO UPDATE）
  在同一事务内全量重算。增量失败自动退回重算，MV 永不陈旧。
- MV 只读：直接 `INSERT/UPDATE/DELETE` 或 `DROP TABLE` 会报
  `NotSupportedError`（提示改用 `DROP MATERIALIZED VIEW`）。
- 已知限制：维护注册表是会话级的——重开库后物理表仍在，但不再随基表
  维护（需手动 `DROP MATERIALIZED VIEW` 后重建）；`ALTER` 物化视图未支持。
- delta 用 `CREATE TABLE __mv_delta_N AS SELECT * FROM (VALUES …)` 快照新行，
  非标量（datetime 等）列类型触发回退重算。

## 自动统计的零成本 NDV 刷新

autostats 跨过阈值时，若表的写入路径分段元数据仍覆盖全部活行
（会话内创建、期间无 UPDATE/DELETE/MERGE/upsert），会做一次**零扫描**
的 `n_distinct`/`null_frac` 刷新（min/max 多样性 + 字典规模反演的混合
估计，见 `docs/literature.md` 的 arXiv:2603.24606 卡）；否则回退全量
ANALYZE。元数据估计的 `n_distinct` 不参与 xBound 硬下界
（`stats_sample_rows` 置哨兵 1 保持保守），改动账照常清零。
重开库后元数据不跨会话，首次 autostats 触发回退全量 ANALYZE。

## LIKE 页级指纹剪枝

- 写入路径零额外 I/O：插入时顺带把每行字符串值的三元组记入该页该列的
  BloomMask，按 (页, 列) 累积（堆选页不是严格追加序，行会交错落页，
  所以不做"封页"——指纹只宽不窄，跳过永远安全）。
- 查询侧：单表查询的 WHERE 中「合取项整体是常量模式正向 LIKE/ILIKE」
  时，绑定器提取模式的必需三元组（固定字面块长度 ≥ 3；短块与纯通配符
  不产生提示）；执行器用已封页的 bloom 检查：某页缺少任一必需三元组
  ⇒ 该页不可能有匹配行 ⇒ 整页跳过解码。`ESCAPE` 子句按 SQL 语义处理；
  无 `ESCAPE` 时反斜杠是普通字面量（与 DuckDB 一致）。
- 剪枝是单向安全的：只会少剪，不会错剪。指纹失效（UPDATE/DELETE/
  MERGE/UPSERT 后失效、重开库后无指纹）时自动退回全页扫描，结果不变。

## 页级 zone map 剪枝（范围 / 相关列对 / IN / IS NULL）

- 写入路径零额外 I/O（与 LIKE 指纹同一收集器）：插入漏斗顺带把每行的
  可比较标量（数值/字符串）记为该页该列的 (min, max)，按 (页, 列) 累积
  （不做"封页"：堆选页不是严格追加序，行会交错落页；指纹只宽不窄，
  跳过的页永远安全）。NULL 不进 zone 但会留痕——「有 zone 且没见过
  NULL」的页才是「该列无 NULL」的可靠证据（`IS NULL` 剪枝只剪这类页）。
- 查询侧提示（单表、基表 Scan，与 LIKE 提示同一收集点）：
  - 范围/等值（`>`/`>=`/`<`/`<=`/`=`、`BETWEEN`、常量两侧翻转）：
    页区间与 bound 无交 ⇒ 页不可能有匹配行；
  - 同列 OR-of-ranges（`id > 100 OR id < 50`，OR 链任意深度）：
    析取语义，页必须被**所有**分支排除才可剪（任一分支命中就保留）；
    跨列 OR 不产生提示（单列 zone 无法判跨列析取）；
  - `IN (常量列表)`：析取语义，页 zone 不含任何一个值才可剪
    （与单列合取项方向相反，单独成字段）；
  - `IS NULL`：只剪被证明「该列无 NULL」的已封页；
  - 相关列对（Pando 式逻辑分区思想）：两个不同列的等值项组合，
    页内共现值集合（page → pair → {(v1, v2), ...}）不含该组合
    ⇒ 可剪。列数 ≤ 6 的可比较列自动跟踪全部列对（内存代价与
    剪枝收益的平衡点），NULL/bool 参与的对整体跳过。
- 失效契约：VACUUM / VACUUM FULL 会重排堆页（行跨页移动），整表
  zone map/共现值随之过期，执行器在两条路径上显式失效；在线/增量
  VACUUM 不搬活行，zone 保持有效。UPDATE/DELETE/MERGE/UPSERT 与
  LIKE 指纹共用失效路径。
- 剪枝单向安全：只会少剪不会错剪；失效时自动退回全页扫描，结果不变。
- 内存有界（Sieve 式 learned skipping 的约束）：指纹按页累积，容量上限
  ``FINGERPRINT_MAX_PAGES``（8192 页）；超限淘汰最久没被观测的页——淘汰页
  没有 zone、按保守扫描处理，长跑库上指纹内存不再线性增长。
  oracle：`tests/unit/test_page_zone_map_oracle.py`（差分 + VACUUM
  失效 + 三个负向对照）、`tests/unit/test_page_pair_zone_oracle.py`
  （共现 zone + 功能依赖形状 + 负向对照）。

## 明确不支持（会报 `NotSupportedError`）

| 语法 | 原因 |
|---|---|
| `CHECK` 子查询 / 聚合 | 约束表达式必须是行内标量表达式，不能包含 `SELECT` / `WITH` 或聚合函数 |
| 唯一/主键延迟 | `UNIQUE` / `PRIMARY KEY` 支持 `DEFERRABLE` / `INITIALLY DEFERRED`；事务内允许暂存重复键，提交或 `SET CONSTRAINTS ... IMMEDIATE` 时统一校验，`NULL` 不参与唯一性比较 |
| 外键级联 / 延迟检查 | `ON DELETE` 与 `ON UPDATE` 均支持 `RESTRICT` / `CASCADE` / `SET NULL` / `SET DEFAULT` / `NO ACTION`；`MATCH` 支持 `SIMPLE` / `FULL`，不支持 `PARTIAL`；`DEFERRABLE INITIALLY DEFERRED` 与事务内 `SET CONSTRAINTS ... DEFERRED/IMMEDIATE` 支持提交前/立即检查；`SET NULL` / `SET DEFAULT` 支持列级 `(col...)`；`ADD CONSTRAINT ... NOT VALID`（外键与 CHECK）+ `VALIDATE CONSTRAINT` 支持分批校验存量行 |
| 触发器 / 存储过程 | 未实现 |
| 事务隔离级别切换 | 内部固定快照隔离 |
| 二进制大对象 / 溢出页 | 行大小硬上限，超限报错而非截断 |
| `ON CONFLICT` 约束目标 | 支持 `DO NOTHING` / `DO UPDATE SET` / `DO UPDATE ... WHERE` / `excluded.col`；列组合或 `ON CONSTRAINT name` 必须映射到一个唯一索引 |
| `HAVING` 里引用 SELECT 别名 | 别名不进入聚合输出 schema；请重复写聚合表达式 |
| 服务端 SQL 级 `PREPARE` / `EXECUTE` | 只支持 wire 协议的 Parse/Bind，不支持 SQL 文本里的 PREPARE |
| autovacuum / 后台触发 | 死行账（DELETE 记 affected，UPDATE/UPSERT 每条改写记 1）存在内存里，提交路径收尾时若跨过 `max(autovacuum_threshold, autovacuum_scale_percent% × 行数)`（默认 50 / 10%）就顺手回收一次，`--no-autovacuum` 关闭；脏账不落盘，重启归零。整表回收要独占（等其它事务退出）；`--autovacuum-pages n` 改走按页增量，只做 tombstone + compact，死根索引项同步摘除、空槽可复用，可与并发快照共存。`--autovacuum-interval-ms n`（默认 0 = 不起线程）另起一个 daemon 回收线程，按 naptime 自己扫目录，提交点记欠账时叫醒它。`ANALYZE` 仍须显式执行 |
| 统计直方图 / 范围分位 | 数值列 16 桶等宽；字符串列 16 桶等频（按排序实际值分桶）；日期等其它类型暂未做。`SAMPLE n` 时 `n_distinct` 用 Haas–Stokes 估计量外推，样本全不重复判为唯一列 |
| 目录历史自动回收 | 版本窗口只在写下一个版本（DDL）时按预算裁剪；不写 DDL 想立刻省空间用 `VACUUM CATALOG`，没有后台任务 |
| 缩小数据文件 / 回收根记录 | `VACUUM` 本身不缩文件（`VACUUM ... SHRINK` 会截尾）；普通 VACUUM 保页号、不搬中间空洞，要搬用 `VACUUM FULL`；在线/增量模式只保活行 RID，整行已死的根记录与空洞槽位会回收，文件仍需 `SHRINK` / `FULL` 才缩 |

## 已知的行为细节

- `SELECT FROM` 这类把关键字当列名的笔误会在解析阶段报错，不会被静默解释成
  "列名叫 FROM"。
- `ORDER BY` 先按输出别名解析，解析不到再按输入列编译成隐藏列。
- `ORDER BY ... NULLS FIRST/LAST` 已实现；默认 `ASC` 时 `NULL` 最后、`DESC` 时
  `NULL` 最前，可使用 `NULLS FIRST` / `NULLS LAST` 逐键显式覆盖。
- `SAVEPOINT` 是事务内保存点：`ROLLBACK TO` 会撤销保存点之后的页写入
  和 DDL/目录对象变更，事务继续保持活动；`RELEASE` 连同它之后建立的
  保存点一起释放。保存点不写 WAL、不跨连接持久化。
- `ON CONFLICT DO NOTHING` 在没有冲突目标时会把任意唯一索引冲突都当作
  "跳过"；写了 `(col, ...)` 目标时只跳过该唯一索引上的冲突，其它唯一索引
  冲突仍会报错。`DO UPDATE` 的目标列必须精确匹配一个唯一索引；
  支持在旧行上求值的 `DO UPDATE ... WHERE`、`excluded.col`，以及
  `ON CONFLICT ON CONSTRAINT 索引名`。
- 单列等值条件与单列范围条件（`>` / `>=` / `<` / `<=` / `BETWEEN`）在列上有索引时
  会走索引；范围谓词仍由上层 `Filter` 复核。`AND` 链上同一列的多个范围条件会取交集
  合并成一个索引区间（下界取最大、上界取最小，开闭取更严格的一侧）；混入其他列、
  等值、`OR` 或 `NULL` 的仍退回全表扫描 + `Filter`。
- 索引入口会先校验字面量与列类型是否可比较：类型不符（如 `BOOLEAN` 列上
  `flag = 1`）的谓词退回全表扫描路径，由表达式编译统一抛 `TypeMismatchError`，
  索引路径不会改变谓词语义。复合等值索引只在索引列恰好覆盖全部等值列时命中，
  否则多出来的等值条件会被静默丢弃，故退回 `Filter`。
- `DISTINCT` 在 `ORDER BY` 之前生效（按输出列去重，隐藏排序键不参与）。
- `LEFT JOIN` 的右侧无匹配时补 `NULL`；`RIGHT JOIN` 的左侧、`FULL JOIN` 的两侧同理。
- 哈希连接默认构建右侧；`INNER` 连接若左侧估算更小则构建左侧，`EXPLAIN`
  会显示 `[build=left/right]`。
- `CROSS JOIN` 与逗号连接等价，不写 `ON`。逗号连接会从 `WHERE` 顶层 `AND`
  中提取跨表的 `列 = 列` 作为哈希键；完整 `WHERE` 仍保留为 `Filter` 兜底。
- 3–8 个无显式 `JOIN` 的逗号连接源可能被左深动态规划重排；输出列顺序会
  还原为 SQL 书写顺序，`EXPLAIN` 标记 `[order=dp]`，但无 `ORDER BY` 时行
  顺序不保证稳定。最外层连接下还会逐条展开候选顺序的代价
  （`candidate 1/N* a, b, c: rows≈N cpu≈N total≈N`，`*` 为胜出者）。
- `HAVING` 作用在聚合输出行上：分组键与聚合结果之外的原表列不可见。
- `GROUP BY` 表达式按语法树同形匹配：`SELECT id % 2 ... GROUP BY id % 2` 合法；
  `GROUP BY id % 2` 与 `GROUP BY id%2` 视为同一个表达式。
- `COUNT(*)` 在没有 `GROUP BY` 且输入为空时返回 `0`，`SUM` 返回 `NULL`。
- 除以 0 报错而不是返回 `NULL`。
- `UPDATE` 的赋值表达式在**旧行**上求值（`SET a = a + 1` 语义正确）。
- `CREATE OR REPLACE TABLE`（含 `CREATE OR REPLACE TABLE ... AS SELECT`）与
  DuckDB 对齐：同事务内先删旧表再建新表，建表失败时旧表回滚保留；
  旧表被视图/外键依赖时按 `DROP TABLE`（非 CASCADE）规则拒绝；
  不能与 `IF NOT EXISTS` 同用。
- `DROP MACRO [IF EXISTS] name` 与 DuckDB 对齐；宏创建/替换/删除都会推进
  `schema_version`，确保 `parse_sql` 缓存的 AST 不会命中过期计划。
- 字符串/列表标量函数补齐：`TRIM/LTRIM/RTRIM` 可选字符集、`LPAD/RPAD`、
  `STRPOS`、`LIST_FIRST/LIST_LAST/LIST_ANY_VALUE`、`LIST_SORT(list, 'ASC'|'DESC')`；
  `ORDER BY` 非整数常量字面量按 DuckDB 抛 `BinderError`。
- CTE 接受 `AS MATERIALIZED` / `AS NOT MATERIALIZED` 提示词（PostgreSQL /
  DuckDB 语法），本库 CTE 统一物化执行，提示不改变语义。
- 聚合 `MODE`、`ARG_MAX(arg, val)`、`ARG_MIN(arg, val)`、
  `APPROX_COUNT_DISTINCT` 与 DuckDB 对齐：`MODE` 忽略 NULL、平手顺序属
  实现定义；`ARG_MAX/ARG_MIN` 忽略键为 NULL 的行、平手保留先出现者；
  `APPROX_COUNT_DISTINCT` 采用精确去重计数（误差 0）。

### 与 DuckDB 的有意差异

- `1 / 0`：本库沿 PostgreSQL 语义报除零错误；DuckDB 返回 `inf`。
- 无 `RETURNING` 的 `INSERT`：本库在 Python API 返回空结果集、在 PG wire
  协议里通过命令标签返回影响行数；DuckDB 的 Python API 返回一行计数。

## 类型

| 类型 | 范围 / 说明 |
|---|---|
| `INT` | 32 位有符号 |
| `BIGINT` | 64 位有符号 |
| `VARCHAR(n)` | n 为字符数上限，按 UTF-8 字节存储 |
| `TEXT` | 不限长度（受页大小限制） |
| `BOOLEAN` | `TRUE` / `FALSE` |
| `FLOAT` | IEEE754 double |

隐式转换只允许 `INT → BIGINT`、`INT → FLOAT`。其余需要显式 `CAST`，否则报类型错误。
显式 `CAST(FLOAT AS INT/BIGINT)` 与 `TRY_CAST` 按 IEEE 最近偶数舍入
（对齐 DuckDB 的 `DOUBLE → INT` 与 PostgreSQL `rint()`）；含小数点或指数的
字符串也先按浮点解析再舍入。隐式 `FLOAT → INT` 仍被禁止，范围越界在显式
CAST 下报错、`TRY_CAST` 下返回 `NULL`。
`NULL` 字面量是 `unknown` 类型：它可以被 `UNION` / `CASE` / `COALESCE` 的另一侧
吸收，`SELECT NULL + 1` 也会返回 `NULL` 而不是报类型错误；单独 `SELECT NULL`
或 `CREATE TABLE AS SELECT NULL` 时，输出/落表类型会归一成 `TEXT`。
