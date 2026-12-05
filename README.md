# 512e-on-4Kn 单盘写合并演练

旧虚拟机迁到 **4 KiB 物理扇区** 的盘后，仍沿用原来的 **512 字节逻辑扇区地址**。
本服务用 FastAPI + SQLite 模拟这块单盘的 512e 转换层：按逻辑扇区受理编号写请求，
由值班员逐轮推进合并落盘，可注入写盘失败，读取只见已落盘数据。

## 实现

### 几何与映射
- 逻辑扇区 512 B × 8 = 物理块 4 KiB；`lba → (block_no = lba // 8, offset = (lba % 8) * 512)`
- 单盘容量由 `DISK_BLOCKS` 控制（默认 64 块 = 512 个逻辑扇区 = 256 KiB）

### 数据模型（SQLite，`DB_PATH`，容器内 `/data/drill.db`）
| 表 | 内容 |
|---|---|
| `blocks` | 已落盘的 4 KiB 块镜像（唯一的"真实盘面"） |
| `writes` | 写请求：编号 `id`、lba、所属块、512 B 载荷、状态、`applied_round` |
| `rounds` | 轮次日志：物理写尝试次数、目标块、是否注入失败、成功与否、落盘的写编号 |
| `meta` | `current_round` |

### 核心语义
- **受理**：`POST /writes` 分配写编号，状态 `pending`；载荷给 `data_hex`（1024 个十六进制字符）或 `fill`（单字节填充，方便演练）。
- **推进**：`POST /rounds/advance` 每轮**最多一次整块物理写**。
  - 选块：默认取最老待写所在的块（可用 `block_no` 覆盖）；无待写则本轮空转。
  - 合并：同块全部待写**按受理顺序**做 read-modify-write，同 LBA 后受理者生效，**其余字节照旧**。
  - `{"idle": true}`：空等一轮（0 次物理写），等同块后续写请求攒批。
  - `{"fail": true}`：本轮写盘失败——块镜像不变、涉及请求保持 `pending`，后续轮次可继续。
- **读取**：`GET /sectors/{lba}` / `GET /blocks/{n}` 只查 `blocks` 表 → **只见已落盘数据**。
- **查询**：`GET /writes/{id}` 给出完成轮次 `applied_round`；`GET /rounds` 给出各轮 `physical_write_attempts`。

### 并发一致性（双进程共用一个盘卷）
两个服务进程可同时挂同一 `DB_PATH`。修复后（见下）：
- 所有写操作（受理、推进、重置）在 `BEGIN IMMEDIATE` 事务内完成。一轮的“读当前轮次 + 读盘面 + 合并待写 + 落块 + 改写入状态 + 写轮次日志”是一个数据库写锁下的单一提交，因此**写入完成轮次、盘面、轮次日志永远来自同一次提交**。
- 竞争时先**等候**（`DB_BUSY_TIMEOUT_MS`，默认 5000 ms），拿到锁后按**最新已提交盘面与待写队列**推进；等超时则返回 **409 + `Retry-After: 1`**（body `retryable: true`）。提示重试的请求**不占轮次、不改盘面、不改写入状态**（事务已回滚）。
- 读盘是 SQLite 快照读；一个 4 KiB 块要么整体是合并前镜像、要么整体是合并后镜像，合并期间不会读到半截块，也不会读到待写。

**修复要点**（原 `app/main.py` 的两处根因）：
1. `_lock` 是进程内 `threading.Lock`，对共用同一 SQLite 文件的另一进程完全无效 → 两个进程可同时对同一批 pending 各推进一轮，同一笔写被记进两个成功轮次。
2. Python `sqlite3` 默认 `isolation_level=""` 会把 `BEGIN` 推迟到第一条 INSERT：`current_round`、盘面镜像、待写列表都在事务外读取。两个进程即使串行进入写事务，后提交者仍可能拿**旧块镜像**覆盖刚落盘的扇区。
   现在改为 `isolation_level=None` + 显式 `BEGIN IMMEDIATE` / `COMMIT`（`db(write=True)`）+ 锁冲突返回 `RetryLater` → 409。


### API 一览
| 方法/路径 | 说明 |
|---|---|
| `POST /writes` | 受理一笔逻辑扇区写，返回编号 |
| `GET /writes` `GET /writes/{id}` | 列表 / 按编号查状态与完成轮次 |
| `POST /rounds/advance` | 推进一轮（`fail` / `idle` / `block_no` 可选） |
| `GET /rounds` `GET /rounds/{n}` | 各轮物理写尝试次数与结果 |
| `GET /sectors/{lba}` `GET /blocks/{n}` | 读已落盘数据（hex） |
| `GET /state` `POST /reset` `GET /healthz` | 盘面概览 / 清空重练 / 健康检查 |

## 运行

```bash
docker compose up --build
# 进程 A 的 /docs: http://localhost:8000/docs
# 进程 B 的 /docs: http://localhost:8001/docs  （与 A 共用 drill-data 卷）
```

两个 Compose 服务（`disk-drill-a` / `disk-drill-b`）是同一镜像的两个独立进程，
共享 `drill-data` 卷上的 `/data/drill.db`，即同一盘面、同一待写队列、同一轮次日志。
每个服务都有各自的 `/docs`。

本地开发（无 Docker 时，同样起两个进程共用一个 DB）：

```bash
pip install -r requirements.txt
DB_PATH=./drill.db DB_BLOCKS=64 uvicorn app.main:app --port 8000 &
DB_PATH=./drill.db DB_BLOCKS=64 uvicorn app.main:app --port 8001 &
```

自动化自测（仅标准库）：

```bash
# 单进程回归
BASE_URL=http://127.0.0.1:8000 python3 scripts/selftest.py
# 双进程/单卷并发（同块并发推进、合并时读盘、失败续写、409 重试）
BASE_URL_A=http://127.0.0.1:8000 BASE_URL_B=http://127.0.0.1:8001 \
  DB_PATH=./drill.db python3 scripts/concurrency_test.py
```

## 从 /docs 自测（双进程：两个浏览器标签，8000 与 8001）

单进程的“受理 → 推进 → 同块再交 → 失败 → 续写”流程见 `scripts/selftest.py`。双进程演练：

1. 在 **A**（8000/docs）`POST /reset` 清场。
2. **A** `POST /writes` `{"lba": 3, "fill": "aa"}`；**B** `POST /writes` `{"lba": 4, "fill": "bb"}`（同块 0）。
3. **A** 与 **B** 几乎同时各点一次 `POST /rounds/advance` `{}`。观察：只有一轮实际成功、两笔写只出现在**一个**成功轮次里；另一轮要么空转（无待写）要么 409 提示重试，不占轮次。
4. `GET /blocks/0`（A 或 B 都可）→ 合并后整块完整：扇区 3=`aa…`、扇区 4=`bb…`，其余仍为旧值。
5. 在 **B** `POST /rounds/advance` `{"fail": true}`（先由 A 交一笔 `lba 0`）：该轮 `success=false`、`physical_write_attempts=1`，盘面不变、写仍 `pending`；随后在 **A** `POST /rounds/advance` `{}` → 续写成功，`GET /writes/{id}` 的 `applied_round` 指向该轮。
6. 在 `GET /rounds` 核对：每轮 `physical_write_attempts` ∈ {0,1}，`applied_write_ids` 无重复，轮号连续。


## 实测结果

本环境没有 Docker 守护进程，`docker compose` **未实际启动**（见待补项）；改用两只等价的本机
uvicorn 进程（FastAPI 0.165.1 / uvicorn 0.55.0 / pydantic 2.14.4 / Python 3.11）**共用同一 SQLite 文件**，
对同一代码完成全部实测：

- 单进程回归 `scripts/selftest.py`：**36/36 通过**（待写不可见、同块按受理顺序合并、其余字节照旧、
  失败注入后原块照读且保持 pending、续写成功、idle 合并、按编号查完成轮次、尝试次数 `[1,1,1,0,1,1]`、参数/越界）。
- 双进程/单卷 `scripts/concurrency_test.py`：**29/29 通过**（连续重跑 3 次均为 29/29），覆盖：
  - **同块并发推进**：两进程同时推进 block 0 多轮，轮号连续、每轮至多 1 次物理写；120/160 笔受理写
    **每笔只出现在一个成功轮次**，日志无重复、无遗漏；每笔 `GET /writes/{id}` 的 `applied_round`
    与列出它的轮次一致（两进程交叉查询验证）。
  - **旧块覆盖扇区**：两进程各持一笔同块写（`sector0=bb`、`sector1=cc`）同时推进，最终
    `sector0=bb…`、`sector1=cc…`，另一笔的合并没有用旧镜像抹掉刚落盘的扇区。
  - **合并时读盘**：3 个读线程持续读 `GET /blocks/0`、`GET /sectors/3`；合并前后只可能读到
    完整旧块（全 00）或完整新块（8 个扇区各不同），**0 次撕裂**；合并完成前待写不可见。
  - **模拟失败后的续写**：B 进程注入 `{"fail":true}` → 本轮 `attempts=1/success=false`、盘面不变、
    写仍 `pending` 且无 `applied_round`；随后 **A 进程**继续推进 → 同一批写落盘、完成轮次更新。
  - **提示重试**：外部进程直连 SQLite 持有写锁至超过 busy timeout → `advance` 返回
    **409 + `Retry-After: 1`**；随后核对 `/rounds` 与 `/state` 均未变化（不占轮次、不改盘面/写入状态）；
    释放锁后重试成功且恰好消耗一轮。
  - 高并发压力：2 写线程 + 6 推进线程（两进程共 120 笔写入/720 次推进请求），日志 120 条、唯一 120、
    0 重复 0 遗漏，`physical_write_attempts ∈ {0,1}`，完成轮次全部一致。
- **回归对照**：把同一测试跑在修复前的基线代码上（两进程同卷），复现了原缺陷——
  33 笔受理写对应 57 条日志记录（同一写被记进多个成功轮次）、日志重复；锁竞争下 `advance` 直接 500
  而不是 409。
- 双进程启动竞争：两进程同时对一个全新 DB 卷启动，均正常建表并服务（启动事务会重试锁）。
- 重启持久化：同一 SQLite 文件重启后 `current_round`、`applied_round`、盘面均保留。

## 待补项

- **Compose 未实测**：本环境无 Docker、无特权/用户命名空间，无法构建与 `docker compose up`。
  `docker-compose.yml`（双服务共用 `drill-data` 卷）已通过 YAML 解析与本地双进程等价演练，
  仍需在有守护进程的环境执行 `docker compose up --build` 复核端口（8000/8001）与卷挂载。
- 409 重试目前由调用方（值班员/客户端）手动执行；未实现自动重试/退避（仅提示 `Retry-After`）。
- 锁等待上限 `DB_BUSY_TIMEOUT_MS` 固定为环境变量配置，未按请求体覆盖；极高竞争下可能连续 409，属预期降级。
- 故障注入仅支持"指定某轮失败"；未模拟随机故障、部分写（torn write）、物理块写原子性差异。
- 单盘固定几何（4 KiB/512 B、64 块）；不支持多盘、4Kn 原生模式或动态扩容。
- 无认证、无审计日志/指标导出；未做进程崩溃中途（WAL 恢复）的断言。
- 测试为脚本化 e2e，未补 pytest 单元测试与 CI。
