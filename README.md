# BSON 冷备归并工作台

把各站点的 `.bson` 冷备**分批归并**、严格校验、脱敏后导出，供测试库恢复使用。
面向“坏流导致崩溃/爆内存、误合入难回退、经 JSON 丢失原生类型”三类问题而设计。

* 零第三方依赖，仅用 Python 3.11+ 标准库；
* 全程流式处理，**内存不随文档数量或虚报长度增长**；
* 不经过 JSON：原始 BSON 字节落盘，导出时保留原生类型、字节与字段顺序；
* 内置合法/畸形样本，可一键验证拒收与统计；
* Docker Compose 一键启动。

## 快速开始

### Docker Compose

```bash
docker compose up --build
# 浏览器打开 http://localhost:8080
```

数据持久化在命名卷 `bson-bench-data`（容器内 `/data`）。

### 本地直接运行

```bash
DATA_ROOT=./data PORT=8080 python3 -m app.server
```

### 运行测试

```bash
./run_tests.sh
# 或单独：python3 -I tests/test_codec.py
```

测试全部以 `python3 -I`（隔离模式）运行，避免当前目录或用户站点包中的
同名模块（如被植入的 `json.py`）被解释器加载。

## 支持的 BSON 范围（BSON v1.1 子集）

| 类型 | 线类型字节 |
| --- | --- |
| String | `0x02` |
| Document | `0x03` |
| Array | `0x04` |
| Binary（任意子类型，原样保留） | `0x05` |
| Boolean | `0x08` |
| Null | `0x0A` |
| Int32 | `0x10` |
| Int64 | `0x12` |

其他类型（如 Double、ObjectId、Timestamp、Decimal128 等）一律拒收。

**单篇文档硬上限 16 MiB**（`app/bson_codec.py: MAX_DOC_BYTES`）。

## 顶层文档契约

每篇文档必须满足：

* `_id`：非空字符串；
* `rev`：**非负 64 位整数**（线类型必须是 int64，int32 不算）；
* `deleted`：可选布尔值；
* 同批次内 `_id` 唯一。

## 拒收规则（整批原子拒收，进程存活，现库不变）

下列任一情况都会拒收**整个批次**，并在界面/响应中给出
**文档号、字节偏移、原因**三元组：

1. 元素类型不在白名单（编码非法）；
2. 内层文档/数组声明长度越出父边界；
3. 同层重名键（数组还要求键名为从 0 起的连续十进制字符串）；
4. 单篇超过 16 MiB，或长度字段本身非法；
5. 必填字段缺失/类型不符、`rev` 为负、`_id` 为空串；
6. 流截断（长度声明与实际字节不符、缺少 NUL 终止符、非法 UTF-8 等）；
7. 同批 `_id` 重复。

拒收时上传的临时文件立即删除，数据库不写入任何内容。

## 归并语义

* 跨批同 `_id`：仅保留 **rev 更高**的文档；rev 相等保留既有文档，
  新文档计入**陈旧（stale）**。
* `deleted=true` 写入**墓碑**并隐藏记录；此后 rev 不高于墓碑 rev 的
  写入计入**复活拦截（revived_blocked）**，墓碑保持有效；rev 更高的
  新文档可以正常覆盖。
* **撤回**只允许作用于最近一个未撤回批次（LIFO）。撤回时按摄取前的
  快照把每个受影响 `_id` 精确还原为三种状态之一：
  原记录 / 原墓碑 / 从未出现（absent）。

## 流式导出与脱敏

`GET /api/export` 以 chunked 流式响应逐篇产出 `.bson`：

* `exclude=a.b.c,x.y`：逗号分隔的**点分对象路径**，剔除指定字段；
  数组段用十进制下标（如 `tags.0`）；
* `_id` / `rev` / `deleted` 为保留字段，剔除请求返回 400；
* 未触及元素**逐字节保留**原始线格式（原生类型与字段顺序不变），
  仅重新计算发生变化的外层文档/数组长度；数组删除元素后键名重新连续编号；
* 默认不导出墓碑，可用 `include_hidden=1` 包含；
* 导出文件重新合入空库的结果，与当前可见视图一致（有测试覆盖）。

## HTTP API 摘要

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| GET | `/api/health` | 健康检查 |
| GET | `/api/stats` | 汇总统计 |
| POST | `/api/batches?filename=x.bson` | 上传一个批次（原始 BSON 流） |
| GET | `/api/batches` | 批次列表 |
| POST | `/api/batches/withdraw` | 撤回最近批次，或 body 指定 `batch_id` |
| GET | `/api/records?limit=&offset=&include_hidden=` | 当前视图分页 |
| GET | `/api/records/raw?doc_id=&view=tree` | 原始 BSON 下载 / 带类型结构视图 |
| GET | `/api/samples` | 样本清单 |
| GET | `/api/samples/download?key=` | 下载样本 |
| GET | `/api/samples/oversize` | 流式生成的超限样本 |
| GET | `/api/export?exclude=&include_hidden=` | 流式脱敏导出 |

## 目录结构

```
app/
  bson_codec.py   # 流式分帧、严格校验、保字节剪枝、测试用编码器
  store.py        # SQLite 持久化、归并规则、墓碑、撤回快照、流式导出
  samples.py      # 合法/畸形样本与超限流生成器
  server.py       # 标准库 HTTP 服务与 API
  static/index.html  # 中文工作台页面（原生 JS，无构建步骤）
tests/            # 63 个测试：编解码/剪枝/归并/内存边界/HTTP 端到端
Dockerfile
docker-compose.yml
run_tests.sh
```

## 内存安全设计

* 分帧器只维护“当前帧”的有界缓冲（块大小 64 KiB，单帧上限 16 MiB），
  读到长度头先校验上限，**绝不按声明长度预分配**；
* 摄取时原始字节同步落盘，解析后仅留存轻量元组，解析树立即释放；
* 导出为生成器，逐篇读帧/剪枝/写出；
* 嵌套深度限制 100 层，防止恶意深嵌套耗尽解释器栈；
* `tests/test_memory.py` 用 `tracemalloc` 断言：400 篇文档、1 GiB 虚报
  长度、300 篇摄取与导出等场景下内存增量保持有界。
