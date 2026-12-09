# KVCache-Raft

基于 C++23 的分布式键值存储示例。项目使用 Raft 在多个节点之间选举 Leader、复制日志，并由 KV 状态机执行 `Get`、`Put` 和 `Append` 操作。

## 功能概览

- **Raft 共识**：Leader 选举、心跳、日志复制、提交与应用。
- **KV 服务**：使用跳表作为内存数据结构，支持 `Get`、`Put`、`Append`。
- **RPC 通信**：基于 Protobuf 定义客户端/KV 和 Raft RPC；RPC 帧带有请求 ID，用于关联并发中的请求与响应。
- **持久化与快照**：每个节点保存 Raft 状态、WAL 日志段和快照；KV 状态及客户端请求去重信息会序列化到快照。
- **客户端 Clerk**：读取节点配置，向集群发送操作；遇到非 Leader 或 RPC 失败时尝试其他节点。
- **示例程序**：`server` 启动多个本机节点；`clerk` 运行并发 Put/Get 工作负载。

## 项目结构

```text
include/       项目头文件
src/           Raft、KV 服务、RPC、客户端和持久化实现
proto/         Protobuf 消息及 RPC 服务定义
example/       server 和 clerk 示例程序
docs/          项目开发记录
submodule/     构建所需的外部组件
```

## 构建

### 依赖

- CMake 3.30 或更高版本
- 支持 C++23 的编译器及标准库
- Protobuf（含 CMake package 配置）
- Boost：`serialization`、`program_options`、`context`
- pthread
- 可链接的 `muduo_core` 库（根 CMake 配置预期位于 `submodule/net/lib/`）

首次检出后初始化项目依赖：

```bash
git submodule update --init --recursive
```

在仓库根目录配置并构建：

```bash
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build --parallel
```

可执行文件输出到仓库的 `bin/` 目录。

## 启动三节点集群

在终端 1 中从 `bin/` 目录启动：

```bash
cd bin
./server -n 3 -f test.conf
```

`-n` 指定节点数，`-f` 指定节点配置文件。示例启动器会清空指定配置文件，并为节点分配连续的随机端口。当前 RPC Provider 将节点绑定到 `127.0.0.1`，因此此示例仅供同一主机上的进程通信，其他主机无法连接。

节点配置格式如下（端口由启动器生成）：

```text
node0ip=127.0.0.1
node0port=<port>
node1ip=127.0.0.1
node1port=<port>
node2ip=127.0.0.1
node2port=<port>
```

> **工作目录注意事项：** RPC Provider 将节点地址追加写入当前工作目录下的 `test.conf`。请从 `bin/` 运行服务器，并传入 `-f test.conf`，使启动器、Provider 和客户端使用同一个文件。

## 运行客户端示例

在终端 2 中同样从 `bin/` 目录运行：

```bash
cd bin
./clerk
```

该示例启动 100 个工作线程；每个线程针对自己的 key 执行 100 轮 `Put` 和 `Get`，结束时打印操作统计。客户端从当前目录读取 `test.conf`。

也可以在自己的程序中使用 `mraft::Clerk`：

```cpp
#include "clerk/clerk.h"

mraft::Clerk clerk;
clerk.Init("test.conf");
clerk.Put("greeting", "hello");
clerk.Append("greeting", " world");
std::string value = clerk.Get("greeting");
```

## 持久化文件

服务器在当前工作目录下为每个节点创建持久化文件：

```text
raftNode_<id>_info.txt       Raft 元数据
raftNode_<id>_snapshot.txt   状态机快照
raftNode_<id>_wal/           WAL 日志段
```

由于这些路径相对于当前工作目录，按上述方式从 `bin/` 启动时，数据文件也会生成在 `bin/` 下。

## 协议定义

- [`proto/kvServerRPC.proto`](proto/kvServerRPC.proto)：客户端与 KV 服务之间的 `Get`、`PutAppend` RPC。
- [`proto/raftRPC.proto`](proto/raftRPC.proto)：Raft 节点间的 `RequestVote`、`AppendEntries`、`InstallSnapshot` RPC。
- [`proto/rpcheader.proto`](proto/rpcheader.proto)：带请求 ID 的 RPC 请求/响应帧。