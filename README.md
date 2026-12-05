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
docker compose up --build      # http://localhost:8000/docs
```

本地开发（无 Docker 时）：

```bash
pip install -r requirements.txt
DB_PATH=./drill.db uvicorn app.main:app --port 8000
```

自动化端到端自测（仅标准库）：`BASE_URL=http://127.0.0.1:8000 python3 scripts/selftest.py`

## 从 /docs 自测（先交一笔 → 推进一轮 → 同块再交一笔 → 失败后续写）

1. 打开 `http://localhost:8000/docs`，先 `POST /reset` 清场。
2. `POST /writes` → Try it out → `{"lba": 3, "fill": "aa"}` → 得编号 `id=1`（block 0）。
3. `GET /sectors/3` → 仍全 `00`：**待写对读取不可见**。
4. `POST /rounds/advance` → `{}` → 第 1 轮 `applied_write_ids=[1]`；再 `GET /sectors/3` → 全 `aa`。
5. `POST /writes` → `{"lba": 5, "fill": "bb"}` → `id=2`，同属 block 0。
6. `POST /rounds/advance` → `{"fail": true}` → 第 2 轮 `success=false`；`GET /sectors/3` 仍 `aa`、`GET /sectors/5` 仍 `00`、`GET /writes/2` 仍 `pending`。
7. `POST /rounds/advance` → `{}` → 第 3 轮 `applied_write_ids=[2]`；`GET /writes/2` → `applied_round=3`。
8. `GET /rounds` → 各轮 `physical_write_attempts` 为 `[1, 1, 1]`，第 2 轮 `fail_injected=true`。

## 实测结果

本环境无 Docker 守护进程，Compose 未实际启动；改用等价的本机 uvicorn（FastAPI 0.165.1 / Python 3.11）对同一代码完成实测：

- `scripts/selftest.py` **36/36 通过**，覆盖：待写不可见、同块按受理顺序合并（`aa→cc`）、其余字节照旧、
  注入失败后原块照读且请求保持待写、续写成功、空轮合并（idle 后 block 0 的 `[4,5]` 一轮落盘、
  block 12 等到下一轮）、按编号查完成轮次、各轮尝试次数 `[1,1,1,0,1,1]`、参数校验与越界（404/422/400）。
- 上述 /docs 流程用 curl 逐步复核，输出与预期一致（第 2 轮失败后 `sectors/3` 保持 `aa…`、`sectors/5` 保持 `00…`，第 3 轮续写后 `writes/2.applied_round=3`）。
- 重启持久化：杀掉进程后用同一 SQLite 文件重启，`current_round=3`、`writes/2.applied_round=3`、`sectors/5=bb…` 均保留。

## 待补项

- **Compose 未实测**：本环境没有 Docker，`Dockerfile` / `docker-compose.yml` 未经真实构建运行验证，需在有守护进程的环境 `docker compose up --build` 复核。
- 故障注入仅支持"指定某轮失败"；未模拟随机故障、部分写（torn write）、物理块写原子性差异。
- 单盘固定几何（4 KiB/512 B、64 块）；不支持多盘、4Kn 原生模式或动态扩容。
- 无认证与多值班员并发协商（仅进程内互斥锁）；无审计日志、指标导出。
- 未做崩溃一致性演练（如写盘中途进程崩溃后 WAL 恢复行为的断言）。
- 测试为脚本化 e2e，未补 pytest 单元测试与 CI。
