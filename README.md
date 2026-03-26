<div align="center">

# ⚡ Talos Scheduler

**高性能数据驱动任务调度器**

_Low-overhead abstraction for real-time robotics task scheduling_

![C++23](https://img.shields.io/badge/C%2B%2B-23-00599C.svg?style=for-the-badge&logo=cplusplus)
![TBB](https://img.shields.io/badge/TBB-2021%2B-0071C5.svg?style=for-the-badge&logo=intel)
![License](https://img.shields.io/badge/license-MIT-blue.svg?style=for-the-badge)

</div>

## 📦 项目定位

**Talos Scheduler** 是从 talos 视觉框架 中提取的**核心调度组件**，现作为**独立库**开源。

本仓库仅包含调度运行时，适用于需要高性能任务调度的 C++ 项目。

## 🏛️ 设计理念

> _"构造即正确：正确的数据流应该被类型系统证明，而非调试出来"_

1. **构造即正确**：类型系统 + 构建时验证确保无数据竞争、无死锁、无循环依赖的系统才能构造
2. **数据驱动**：系统的执行由其输入数据的可用性决定，而非显式调用
3. **显式依赖**：所有数据流必须显式声明，静态分析确定执行顺序和并发安全性
4. **零成本抽象**：模板元编程在编译期显著降低运行时开销

## ✨ 核心特性

- **⚡ 锁最小化设计**：SPSC 无锁三重缓冲，SPMC 读写自旋锁（读者无阻塞），运行时无互斥
- **🔒 构造即正确**：类型系统 + 构建时验证确保无数据竞争、无死锁的系统才能运行
- **📊 选择性唤醒**：64-bit mask 驱动，定频系统写入自动触发依赖链
- **🔄 双模执行**：`fixed_rate` 独占线程（CPU 亲和/优先级）+ `pool_compute` TBB 依赖触发
- **📈 性能探针**：内建延迟直方图与吞吐量统计，支持 JSON 导出
- **🔌 ROS2 兼容层**：`Node` + `create_publisher/create_subscription/create_wall_timer` API

### 通道类型

| 类型                      | 说明             | 用途         | 线程安全保证                        |
| ------------------------- | ---------------- | ------------ | ----------------------------------- |
| `spsc<T>` / `spsc_mut<T>` | 单生产者单消费者 | 点对点通信   | 无锁三重缓冲， acquire-release 语义 |
| `spmc<T>` / `spmc_mut<T>` | 单生产者多消费者 | 广播/多订阅  | 读写自旋锁，读者间无阻塞            |
| `res<T>` / `res_mut<T>`   | 共享资源         | 全局状态     | 无锁，由用户保证访问安全            |
| `local<T>`                | 本地变量         | 系统内部状态 | 单线程访问（per-system 实例）       |

### 内存模型

所有通道操作使用 **acquire-release 语义**：

- `write()` / `publish()`：release 语义，保证数据可见性
- `read()`：acquire 语义，保证读到最新数据
- 适用于 x86-64 (TSO) 和 ARM64 (弱内存模型)

## 🚀 快速开始

### 依赖要求

| 依赖              | 版本    | 说明                              |
| ----------------- | ------- | --------------------------------- |
| **C++ 标准**      | C++23   | 概念、折叠表达式、`std::expected` |
| **CMake**         | >= 3.25 | 构建系统                          |
| **Intel TBB**     | 2021.9+ | 线程池与任务调度（内部使用锁）    |
| **spdlog**        | 1.12+   | 日志输出                          |
| **nlohmann/json** | 3.11+   | 性能统计序列化                    |
| **magic_enum**    | 0.9+    | 枚举反射                          |

### 集成方式

#### Option 1: FetchContent (推荐)

```cmake
include(FetchContent)
FetchContent_Declare(
    talos_scheduler
    GIT_REPOSITORY https://github.com/Blackjack200/talos-scheduler
    GIT_TAG master
)
FetchContent_MakeAvailable(talos_scheduler)

target_link_libraries(your_target PRIVATE talos::scheduler)
```

#### Option 2: 作为子目录

```cmake
add_subdirectory(3rdparty/talos-scheduler)
target_link_libraries(your_target PRIVATE talos::scheduler)
```

#### Option 3: 系统安装

```bash
cmake -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build -j
cmake --install build --prefix /usr/local
```

```cmake
find_package(talos_scheduler REQUIRED)
target_link_libraries(your_target PRIVATE talos::scheduler)
```

### 基础用法

```cpp
#include <scheduler/scheduler.hpp>
#include <scheduler/system/components.hpp>

using namespace talos;

// 定义数据类型
struct ImageFrame { /* ... */ };
struct Detection { /* ... */ };

// 定义通道标签（类型安全）
struct CameraTopic {};
struct DetectionTopic {};

int main() {
    // 创建世界与调度器
    World world;
    Scheduler scheduler(world);

    // 添加定频相机系统
    scheduler.add_system<fixed_rate<30, 0, 0>>("camera",
        [](spsc_mut<ImageFrame, CameraTopic> output) {
            ImageFrame frame = capture_camera();
            output.write(std::move(frame));
        });

    // 添加计算系统（依赖触发）
    scheduler.add_system("detector",
        [](spsc<ImageFrame, CameraTopic> input,
           spmc_mut<Detection, DetectionTopic> output) {
            auto frame = input.read();
            if (!frame) return;  // 无新数据
            auto detections = detect(*frame);
            output.write(std::move(detections));
        });

    // 添加追踪系统（订阅广播）
    scheduler.add_system("tracker",
        [](spmc<Detection, DetectionTopic> input) {
            if (auto det = input.read()) {
                update_tracker(*det);
            }
        });

    // 构建依赖图并运行
    if (auto result = scheduler.build(); !result) {
        // 处理构建错误（循环依赖、重复写者等）
        return 1;
    }

    scheduler.run();  // 阻塞直到 stop()
    return 0;
}
```

### ROS2 兼容层

```cpp
#include <scheduler/rclcompat/node.hpp>

using namespace talos::rclcompat;

Node node("vision", scheduler);

// 创建发布者
auto pub = node.create_publisher<ImageFrame>();

// 创建订阅者
node.create_subscription<Detection>([](const Detection& det) {
    process(det);
});

// 创建定时器
node.create_wall_timer(Frequency::Hz_30, [&pub]() {
    pub.publish(capture());
});

// 创建资源访问器
auto tf_buffer = node.create_resource<TfBuffer>();

// 完成注册
if (auto result = node.finalize(); !result) {
    return 1;
}
```

## 🔧 执行策略

### `fixed_rate<FreqHz, CPU, Priority>`

独占线程，定频执行，执行后通知下游系统。

```cpp
// 30Hz, 绑定到 CPU 0, 普通优先级
scheduler.add_system<fixed_rate<30, 0, 0>>("camera", [](auto out) {
    out.write(capture());
});
```

### `fixed_rate_silent<FreqHz, CPU, Priority>`

独占线程，定频执行，**不通知**下游（高频静默更新）。

```cpp
// 500Hz IMU, 绑定到 CPU 1
scheduler.add_system<fixed_rate_silent<500, 1, 0>>("imu", [](auto out) {
    out.write(read_imu());
});
```

### `pool_compute`（默认）

TBB 线程池，依赖触发。当上游系统写入数据时被唤醒。

```cpp
// 默认策略
scheduler.add_system("processor", [](auto in, auto out) {
    auto data = in.read();
    if (data) out.write(process(*data));
});
```

## 📊 可视化与调试

### 打印唤醒链

```cpp
scheduler.print_mermaid_wake_chains();
```

输出 Mermaid 流程图语法，展示哪些系统可以触发计算工作。

### 打印执行层级

```cpp
scheduler.print_mermaid_execution_levels();
```

展示拓扑排序后的执行层级，同一层级内的系统可并行执行。

### 性能统计

```cpp
scheduler.print_stats();
// 或获取 JSON 格式
std::string json = scheduler.get_stats_json();
```

## 🛡️ 构造即正确保证

Talos 通过三层防御将数据流错误消灭在运行之前：

### 编译期保证（Type System）

| 保证项       | 机制                                      | 失败后果 |
| ------------ | ----------------------------------------- | -------- |
| **类型匹配** | `spsc<Topic, Type>` 模板参数              | 编译错误 |
| **读写分离** | `spsc`（读）与 `spsc_mut`（写）为不同类型 | 编译错误 |
| **资源访问** | `res<T>` / `res_mut<T>` 区分可变性        | 编译错误 |

### 构建期验证（`Scheduler::build()`）

| 验证项          | 捕获的错误            | 保证                             |
| --------------- | --------------------- | -------------------------------- |
| **单写者**      | 多系统写入同一通道    | `MultipleWritersError`           |
| **SPSC 单读者** | SPSC 通道被多系统读取 | `MultipleReadersError`           |
| **无孤儿读取**  | 读取无对应写入的通道  | `OrphanedReaderError`            |
| **无循环依赖**  | 系统间循环数据依赖    | `DependencyCycleError`           |
| **全系统可达**  | 计算系统无唤醒来源    | `UnreachableComputeSystemsError` |
| **规模限制**    | 超过 64 个计算系统    | `TooManyComputeSystemsError`     |

### 运行时保证（状态机）

```
Configuring → build() → Built → run() → Running
    ↑                                      |
    └──────── stop() ←─────────────────────┘
```

- **结构不可变**：`build()` 成功后通道拓扑冻结，运行时无法动态创建/销毁通道
- **生命周期隔离**：`run()` 前完成所有验证，运行期无动态分配失败路径

```cpp
auto result = scheduler.build();
if (!result) {
    std::visit([](auto&& err) {
        using T = std::decay_t<decltype(err)>;
        if constexpr (std::is_same_v<T, DependencyCycleError>) {
            // 处理循环依赖
        } else if constexpr (std::is_same_v<T, MultipleWritersError>) {
            // 处理多写者冲突
        }
    }, result.error());
}
```

## 🔗 致谢

设计灵感来自：

- [bevy](https://bevyengine.org/) - 启发了调度器的 System 概念
- [oneTBB](https://github.com/oneapi-src/oneTBB) - Intel 线程构建块

## 📄 许可证

本项目采用 **MIT 许可证** - 详见 [LICENSE](LICENSE) 文件

<div align="center">

**用 🪓 和 💀 构建**

</div>
