# Differential Disk API

单机差分盘服务：在**只读模板镜像**之上提供 4 KiB 定长块的读写与丢弃（TRIM）能力，
数据全部落在本地磁盘，并支持对已丢弃块产生的差分空间进行**在线回收（GC）**。
客机把尾部分区移走后，运维还能通过 API **按 4 KiB 块数在线调整差分盘容量**（扩缩容）。
FastAPI 实现，Docker Compose 一键启动。

## 语义约定

- 定址单位为 **4 KiB 块**，块号从 0 开始，块数由模板镜像大小决定（末尾不足 4 KiB
  的部分按零填充读出）。
- 一个块有三种状态：
  - `template`：从未写过、也未丢弃 → 读模板镜像内容；
  - `data`：已写入 → 读差分数据中的最新内容；
  - `discarded`：已丢弃（或位于被缩容截掉、之后又扩回的范围）→ 在被重写之前
    **始终读零**，该状态持久化，重启不变。
- 重写一个 `discarded` 块会使其恢复为 `data`，读到新内容。
- 回收（GC）释放“发起回收时”已丢弃块 / 被覆盖旧版本所占用的差分数据空间。

## 容量管理（扩缩容）

容量以 **4 KiB 块数**计量，已提交容量（committed capacity）是块接口和容量查询的
唯一依据，持久化在元数据中，**进程重启后保持不变**。

- **扩容**：立即提交，无需逐块写零或登记。新扩出的范围默认读零；曾经被缩掉、之后
  又扩回的范围同样读零（见下方 `removed_ranges`），直到被显式重写。
- **缩容**：只允许截掉“提交时客机读到的内容**全为零**”的尾部。判定按客机真实读到
  的内容进行：
  - `data` 块看差分数据里的最新负载（全零负载也算零）；
  - `discarded` 块与被截范围一律读零；
  - 无差分记录的块按**模板内容**判定（模板尾部非零就会拒绝），模板镜像之外的块读零。
- 尾部存在任何非零块时缩容被**拒绝**，错误响应带回其中一个块号 `block_index`，
  容量保持原样，任何已确认的写入/丢弃都不受影响。
- 两种调用方式：
  - 同步 `POST /v1/capacity`：内部完成尾部核对后直接提交或拒绝；
  - 两阶段 `POST /v1/shrink/start` + `POST /v1/shrink/runs/{id}/commit`：核对在后台
    分批进行，期间客机仍按**原容量**正常读写和丢弃；提交时再做一次权威尾部核对，
    因此非零块不可能被截掉。
- 核对期间，落在待核对尾部里的写/丢弃会使核对令牌（check token）递增、整轮扫描
  重来；**只写保留区（尾部之外）不会干扰核对，无需重扫**。
- 被截掉的尾部记录在 `removed_ranges` 中：对应块号不再可寻址，若之后扩容扩回，这些
  块继续读零；重写其中一个块只会在该范围内“挖开”一个块，邻居仍然读零。

## 存储与回收模型

```
<data_dir>/
├── meta.sqlite          # 容量、块映射、chunk 索引、GC/缩容运行记录（SQLite WAL）
└── chunks/
    └── chunk-<gen>.bin  # 只追加的差分数据 chunk，按“代”管理
```

- 每次写都把 4 KiB 数据**追加**到当前 active chunk（先 `fsync` 落盘，再提交元数据），
  块表通过 UPSERT 指向最新位置；旧版本自然成为垃圾。
- 丢弃只改块状态，不占用数据空间，旧数据引用同时变为垃圾。
- 回收采用**标记-清扫式压缩**：
  1. 启动时封存当前 active chunk（sealed），创建新一代作为写入目标——因此回收
     开始后的所有写入都进新文件，永远不碰正在清扫的旧文件；
  2. 分批把仍指向旧代的有效块搬到新一代，搬迁用**条件 UPDATE**
     （`state/gen/offset` 全匹配才改），并发的重写/丢弃天然优先，不会被搬迁覆盖；
  3. 确认旧代无任何引用后删除其 chunk 文件，磁盘空间立即归还；
  4. 全程后台线程执行，分批之间释放锁，读写请求不会等整轮回收结束。
- 崩溃安全：数据先落盘后提交元数据；进程在回收中途退出只会留下 sealed chunk，
  重启后该次运行标记为 `failed`，可调用 retry 续跑（已搬迁的部分不重复、不回滚），
  已确认的写入和丢弃始终生效。

## 快速开始

```bash
docker compose up --build
# 服务监听 http://localhost:8000 ，交互式文档在 /docs
```

默认会在数据卷里自动创建一个 64 MiB 的稀疏零模板（`AUTO_CREATE_TEMPLATE=true`，
仅用于演示）。生产环境请挂载自己的只读模板镜像，例如：

```yaml
environment:
  AUTO_CREATE_TEMPLATE: "false"
volumes:
  - ./template.img:/data/template.img:ro
  - diff-disk-data:/data
```

也可直接本地运行：

```bash
pip install -r requirements.txt
export DIFF_DISK_DATA=./data DIFF_DISK_TEMPLATE=./template.img
uvicorn app.main:app --host 0.0.0.0 --port 8000
```

## 环境变量

| 变量 | 默认值 | 说明 |
| --- | --- | --- |
| `DIFF_DISK_DATA` | `/data` | 元数据与 chunk 的数据目录 |
| `DIFF_DISK_TEMPLATE` | `/data/template.img` | 只读模板镜像路径 |
| `DIFF_DISK_GC_BATCH` | `256` | 回收单批搬迁的块数 |
| `DIFF_DISK_MAX_BODY_BYTES` | `16384` | 单次请求体大小上限 |
| `AUTO_CREATE_TEMPLATE` | `false` | 模板缺失时是否自动创建（演示用） |
| `TEMPLATE_SIZE` | `64M` | 自动创建模板的大小 |

## HTTP API

### 块操作（原始字节，4 KiB）

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| `GET` | `/v1/blocks/{index}` | 读一个块，返回 `application/octet-stream`，响应头 `X-Block-State` 为 `template`/`data`/`discarded` |
| `PUT` | `/v1/blocks/{index}` | 写一个块，请求体必须恰好 4096 字节 |
| `POST` | `/v1/blocks/{index}/discard` | 丢弃一个块（重写前读零） |
| `GET` | `/v1/blocks/{index}/status` | 只查块状态 |
| `GET` | `/v1/blocks/{index}/data` | JSON 形式读块（base64） |
| `POST` | `/v1/blocks/batch` | 批量写/丢弃，见下 |
| `POST` | `/v1/blocks/discard` | 批量丢弃，请求体 `{"indices":[...]}` |

批量写/丢弃请求体：

```json
{
  "actions": [
    {"index": 20, "data": "<base64，解码后恰好 4096 字节>"},
    {"index": 22, "discard": true}
  ]
}
```

### 容量管理

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| `GET` | `/v1/capacity` | 查询已提交容量（块数/字节数、模板块数、缩容是否进行中） |
| `POST` | `/v1/capacity` | 同步调整到 `{"capacity": <4KiB 块数>}`；扩容立即生效，缩容尾部非零则 409 拒绝 |
| `PUT` | `/v1/capacity` | 同上（语义别名） |
| `POST` | `/v1/capacity/resize` | 同上（语义别名） |
| `POST` | `/v1/shrink/start` | 发起两阶段缩容，立即返回运行记录，尾部核对在后台分批执行 |
| `GET` | `/v1/shrink/runs` | 缩容运行历史 |
| `GET` | `/v1/shrink/runs/{id}` | 查询单次缩容状态：`running`/`done`/`failed`（含 `cursor`、`bad_block`、`check_token`） |
| `POST` | `/v1/shrink/runs/{id}/commit` | 提交缩容；提交时权威复核尾部，非零则 409 并返回一个 `block_index` |
| `POST` | `/v1/shrink/runs/{id}/retry` | 重试失败的缩容核对（从尾部起点重新扫描） |

缩容被拒绝时的响应示例（容量不变）：

```json
{
  "error": "ShrinkRejected",
  "detail": "shrink to 124 blocks rejected: block 126 in the tail is non-zero",
  "block_index": 126,
  "requested_capacity": 124
}
```

### 回收操作

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| `POST` | `/v1/gc/start` | 发起一次回收，立即返回运行记录（后台执行）；已有运行时返回 409 |
| `GET` | `/v1/gc/runs` | 回收运行历史 |
| `GET` | `/v1/gc/runs/{id}` | 查询单次回收状态：`running`/`done`/`failed` |
| `POST` | `/v1/gc/runs/{id}/retry` | 重试失败的回收，已确认的写入/丢弃不受影响 |

### 元信息

- `GET /health`：健康检查（含块数、块大小、GC 是否运行中）
- `GET /v1/stats`：块状态计数、各 chunk 占用、`live_bytes`/`garbage_bytes`

### curl 示例

```bash
# 读模板块
curl -s http://localhost:8000/v1/blocks/10 -o block10.bin -D -

# 写块（恰好 4096 字节）
head -c 4096 /dev/urandom > blk.bin
curl -s -X PUT --data-binary @blk.bin \
  -H 'Content-Type: application/octet-stream' \
  http://localhost:8000/v1/blocks/5 -o /dev/null

# 丢弃 -> 读零
curl -s -X POST http://localhost:8000/v1/blocks/5/discard
curl -s http://localhost:8000/v1/blocks/5 | xxd | head -2

# 查询已提交容量
curl -s http://localhost:8000/v1/capacity

# 扩容 8 个块（扩出范围立即读零，无需写零）
curl -s -X POST http://localhost:8000/v1/capacity \
    -H 'Content-Type: application/json' -d '{"capacity": 16392}'

# 缩容：尾部有非零块时返回 409 和一个块号，容量不变
curl -s -X POST http://localhost:8000/v1/capacity \
    -H 'Content-Type: application/json' -d '{"capacity": 16380}'

# 两阶段缩容：后台核对尾部，客机 I/O 不中断
RID=$(curl -s -X POST http://localhost:8000/v1/shrink/start \
    -H 'Content-Type: application/json' -d '{"capacity": 16380}' \
    | python3 -c 'import sys,json;print(json.load(sys.stdin)["run_id"])')
watch -n1 "curl -s http://localhost:8000/v1/shrink/runs/$RID"
# 核对 done 后提交（提交时还会权威复核一次尾部）
curl -s -X POST http://localhost:8000/v1/shrink/runs/$RID/commit

# 发起回收并轮询
RID=$(curl -s -X POST http://localhost:8000/v1/gc/start | python3 -c 'import sys,json;print(json.load(sys.stdin)["run_id"])')
watch -n1 "curl -s http://localhost:8000/v1/gc/runs/$RID"

# 失败后重试
curl -s -X POST http://localhost:8000/v1/gc/runs/$RID/retry
```

## 测试

```bash
pip install -r requirements.txt pytest httpx
PYTHONPATH=. python3 -m pytest tests/ -q
```

测试覆盖：模板读取与零填充、写/丢弃/重写生命周期、重启持久化、回收空间释放、
回收期间并发重写/丢弃的正确性、失败重试、模拟崩溃后续跑，以及全部 HTTP 接口；
容量部分覆盖扩缩容与按提交容量寻址、缩容拒绝并返回块号、模板/数据/丢弃三类块的
零值判定、截掉再扩回读零、缩容核对期间保留区写入不重扫而尾部写入触发重扫、崩溃后
核对运行标记失败与重试、容量重启持久化，以及容量相关全部 HTTP 接口。
