# Linux 多线程网络文件传输系统（C++17）

面向个人学习和简历展示的小型 Linux TCP 工程：上传、下载、根目录普通文件查询、多客户端并发。分块是 **64 KiB 顺序分块**，不是并行分片或断点续传。

**验收状态：2026-11-26已完成Linux原生Debug构建与最终链接，Debug及ASan/UBSan各8/8 CTest通过；教学上传、完整阻塞、inline阶段、8/64/128MiB资源探针及4处Linux GDB实际断点均已执行通过。真实日志、由运行发现的修复及未覆盖边界见[原生验收记录](docs/NATIVE_VALIDATION.md)。不将这些结果包装成生产性能保证。**

| 本次实际执行 | 结果 |
|---|---|
| CMake + Ninja + MinGW：协议/缓冲构建与 CTest | 1/1通过，内部8组 |
| MSVC：独立线程池编译与运行 | 两组通过，含确定性队列满与退出 |
| MSVC AddressSanitizer：协议/缓冲与线程池 | 8组＋2组通过，无ASan报告；仅Windows平台无关模块，不含LeakSanitizer/UBSan/线程竞态检测 |
| Clang 18：全部14个翻译单元，以 Linux musl 目标严格编译 | ELF目标文件全部生成，退出码0；不是可执行文件链接 |
| Windows GDB 8.1 | 实际命中增量解析断点，观察偏移与调用栈后8组测试通过；不是Linux调试验收 |
| Python测试脚本 | 语法/黄金字节检查、5项辅助函数回归及原生Linux网络/恶意服务端测试已通过 |
| Linux GCC 11.4 + CMake 3.30.5：完整Debug构建和最终链接 | 已通过，含教学服务器 |
| Linux CTest（修复后复验） | **8/8通过**，含真实网络集成、恶意服务端和5项辅助函数回归 |
| 教学上传、完整阻塞、inline epoll阶段 | 通过；教学阻塞入口不要求活动传输硬退出 |
| 8/64/128MiB资源与慢读探针 | 通过，RSS峰值4.691/4.789/4.785MiB；三轮静置FD均7，短写/EAGAIN均非零 |
| Linux ASan+UBSan | **8/8 CTest通过**，启用泄漏检测，无报告 |
| Linux GDB 12.1 | 4个真实函数断点与调用栈、16字节CLI上传及正常退出已记录 |

具体环境、失败调查及命令见 [执行进度](docs/PROGRESS.md)。不虚构吞吐、并发能力或内存测量数据。

没有认证和 TLS，服务端监听 IPv4 所有网卡，**仅用于本机或受信任网络**。不要直接暴露到互联网。

## 1. 架构与范围

```text
阻塞 CLI（一操作一连接）
       ↕ TCP / LFT1
主线程：accept + epoll_wait + 连接注册表 + signalfd
       ↓ try_submit，不等待队列空位
有界任务队列 + 固定 std::thread 工作池
       ↓ 每连接独占一轮
非阻塞 recv/send → 增量协议解析 → 传输状态机 → 同步文件块 I/O
       ↓
关闭 / ONESHOT rearm / 用户态续任务
```

默认主线程分发 + 4 个工作线程，LT + EPOLLONESHOT。无 eventfd、独立文件线程池、第三方网络库或通用框架。同步磁盘读写占用工作线程，不宣称极高并发。

同一连接只执行一次操作；不同客户端进程验证并发。不实现登录、数据库、TLS、子目录、递归、覆盖、秒传、续传或单连接多任务。

## 2. Linux 构建

要求：Linux、C++17编译器（建议GCC>=9）、CMake>=3.20、Python3（集成测试）、GDB（可选）。下列为复现命令；本次实际使用build-linux-debug和build-linux-sanitize，日志见[原生验收](docs/NATIVE_VALIDATION.md)。源码包不包含编译工具；已部署虚拟机的CMake位于项目.tools内，可只对当前终端临时加入PATH。

```bash
if [ -x "$PWD/.tools/cmake-linux/cmake/data/bin/cmake" ]; then
    export PATH="$PWD/.tools/cmake-linux/cmake/data/bin:$PATH"
fi
cmake -S . -B build -DCMAKE_BUILD_TYPE=Debug
cmake --build build -j2
ctest --test-dir build --output-on-failure
```

默认启用 `-Wall -Wextra -Wpedantic -Wconversion -Wshadow -Werror`（GCC/Clang）；如工具链有额外兼容警告，可显式 `-DLFT_WARNINGS_AS_ERRORS=OFF`，不要掩盖真实问题。

ASan + UBSan（原生 Linux GCC/Clang）：

```bash
cmake -S . -B build-asan -DCMAKE_BUILD_TYPE=Debug -DLFT_ENABLE_SANITIZERS=ON
cmake --build build-asan -j2
ASAN_OPTIONS=detect_leaks=1:halt_on_error=1 ctest --test-dir build-asan --output-on-failure
```

不在 Windows 上替换为 Winsock/select。非 Linux 默认仅构建平台无关协议测试。可选的 [Zig 交叉工具链](cmake/linux-zig.cmake) 不提供 Linux 执行环境，其高层驱动在本宿主未完成链接；本轮实际使用 [直接 Clang 检查脚本](tools/check_linux_syntax.py) 完成全部 Linux 目标文件编译。该辅助检查需先用 [工具获取脚本](tools/prepare_cross.py) 的 `--pypi` 选项准备工程内编译器，不是原生 Linux 构建的必要依赖。

## 3. 运行与三种命令

先创建存储目录，再启动：

```bash
mkdir -p storage
./build/server --port 9000 --root ./storage --threads 4 --queue-capacity 128
```

另开终端：

```bash
# 生成一个本地二进制示例，不覆盖既有业务文件时请使用独立测试目录。
python3 -c "from pathlib import Path; Path('local.bin').write_bytes(bytes(range(256))*1024)"

./build/client 127.0.0.1 9000 upload ./local.bin
./build/client 127.0.0.1 9000 list
./build/client 127.0.0.1 9000 download local.bin ./downloaded.bin
sha256sum local.bin storage/local.bin downloaded.bin

# 可显式指定远程普通文件名，支持 UTF-8 与空格。
./build/client 127.0.0.1 9000 upload ./local.bin '中文 空格.bin'
```

- 上传默认取本地 basename；可选 REMOTE_NAME 必须是普通文件名。
- 下载目标父目录必须存在，最终目标必须不存在；不覆盖已有文件或符号链接。
- 服务端根目录由管理员控制，不支持任意远程路径。客户端本地路径可以含父目录。
- 上传先收到 READY 再发送 DATA，收到最终 FINISH 才报告成功。
- 下载只有精确字节数 + FINISH + 无已缓冲多余字节才提交本地临时文件；断开不是成功。
- Ctrl+C 或 SIGTERM 启动安全退出；未完成文件任务允许中止并清理临时文件。

服务端附加选项：

| 参数 | 默认 | 说明 |
|---|---:|---|
| `--max-connections` | 1024 | 最大注册连接数 |
| `--socket-send-buffer` | 系统默认 | 设置 SO_SNDBUF，方便验证背压；Linux 可能调整实际大小 |
| `--inline` | 关闭 | 阶段4诊断模式：同一 epoll/状态机在主线程执行，无线程池 |

## 4. 自动化测试

默认 Linux CTest 目标：

| 测试 | 内容 |
|---|---|
| `protocol_buffers` | 手写黄金字节、往返、半粘包、非法头/字段、UTF-8、缓冲边界、发送偏移 |
| `raii` | fd=0、移动/释放/复用、Socket 描述符关闭责任 |
| `storage` | 临时文件、提交竞争、清理、符号链接/FIFO/设备拒绝、目录限制 |
| `thread_pool` | 确定性队列满立即拒绝、异常兜底、stop/drain/join |
| `connection` | 状态顺序、截断 EOF、用户态预算续任务、真实 socketpair 背压路径 |
| `integration_helpers` | [5项拒绝辅助函数回归](tests/test_integration_helpers.py)：快速ENOTCONN、不得吞成功帧/超时/其他错误 |
| `integration` | CLI、SHA-256、并发、中文空格、冲突、异常断连、半关闭、活动退出 |
| `client_adversarial` | Python 假服务端验证客户端拒绝非法状态、截断及额外数据 |

后三项要求找到Python3；交叉编译时不注册它们，避免误运行ELF。**本次原生Linux的8项均实际通过，Debug与ASan/UBSan日志见[验收记录](docs/NATIVE_VALIDATION.md)。**

独立执行：

```bash
python3 tests/integration.py --server build/server --client build/client
python3 tests/integration.py --server build/server --client build/client --inline-server
python3 tests/client_adversarial.py --client build/client
python3 tests/resource_probe.py --server build/server --client build/client --size-mib 64
```

[资源探针](tests/resource_probe.py) 生成大文件、模拟慢读取，使用 `/proc/PID/status` 和 `/proc/PID/fd` 采样 RSS/FD，校验 SHA-256，并读取服务端实际 `send_eagain`/`short_sends` 计数。计数不足时输出覆盖未确认，不将理论处理冒充实测。RSS 阈值只是回归检查，不是性能基准或严格内存证明。

每个脚本只清理自己的临时目录，网络和子进程有超时；不要对非测试存储目录运行破坏性手工命令。

## 5. 六阶段学习入口

教学阻塞服务端隔离在 [stages](stages/blocking_server.cpp)，默认不编译，不与最终服务器共用启动入口。需要复现实验时：

```bash
cmake -S . -B build-stages -DCMAKE_BUILD_TYPE=Debug -DLFT_BUILD_STAGES=ON
cmake --build build-stages -j2
# 阶段2：阻塞上传
python3 tests/integration.py --server build-stages/blocking_server --client build-stages/client --blocking --upload-only
# 阶段3：阻塞上传/下载/列表
python3 tests/integration.py --server build-stages/blocking_server --client build-stages/client --blocking
# 阶段4：最终同一核心的单线程 epoll
python3 tests/integration.py --server build-stages/server --client build-stages/client --inline-server
# 阶段5/6：默认线程池
ctest --test-dir build-stages --output-on-failure
```

教学阻塞服务器不保证活动连接及时响应 SIGTERM，只用来理解闭环；最终服务器不采用这个限制。每阶段调用链、状态、实际结果和下一步见 [阶段记录](docs/PROGRESS.md)。

## 6. 关键限制与资源策略

- 文件最大 1 TiB；消息体/数据块最大 65536 字节；文件名最大 255 字节。
- 接收缓冲 131096 字节；待发送最多一个帧（65548 字节）；解析/编码有额外有界块副本，不是零拷贝。
- 每轮网络字节预算 256 KiB、接收帧32个、循环步骤128、目录扫描最多128项。
- 目录最多扫描10000项（含跳过项），条目响应最多4 MiB，超出明确失败。
- 下载当前帧发送完才读下一块；上传按块落盘，不把整个文件装入内存。
- 队列满可中止相应连接，客户端会失败；系统不承诺过载请求都成功。
- 无传输/空闲超时；慢客户端可占一个连接槽，但不会阻塞等待网络的工作线程。最大连接数限制总资源。
- 普通文件同步 I/O 仍可能卡住线程；退出不保证固定毫秒时限，不等待所有文件任务完成。
- 成功提交不承诺断电持久性；未加 fsync。存储文件系统必须支持同目录硬链接。
- linkat 发布成功后若临时名删除失败，记录告警并析构重试；不删除已提交目标。极端文件系统/权限故障可能留下内部临时名。
- 最终确认丢失时，客户端可能不知道服务端已提交；不提供幂等重试或分布式事务语义。

## 7. 源码与文档

- [协议和缓冲](include/lft/protocol.hpp)、[Connection 状态](include/lft/connection.hpp)、[事件循环](src/server.cpp)、[线程池](src/thread_pool.cpp)、[安全文件 I/O](src/storage.cpp)、[客户端](src/client.cpp)。
- [协议说明](docs/PROTOCOL.md)。
- [架构与所有权](docs/ARCHITECTURE.md)。
- [关键问题解释](docs/KEY_QUESTIONS.md)。
- [GDB 调试](docs/DEBUGGING.md)。
- [简历、三分钟介绍与问答](docs/PRESENTATION.md)。
- [阶段进度与实际验证](docs/PROGRESS.md)。
- [原始要求映射与验收边界](docs/REQUIREMENTS.md)。
- [Linux原生验收及实际日志](docs/NATIVE_VALIDATION.md)。

本项目源码不能替代实际运行证据。先在 Linux 完成可复现验收，再把对应功能写成经过验证的简历成果；没有性能数据就不填写性能指标。
