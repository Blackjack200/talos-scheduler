/**
 * @file simple_pipeline.cpp
 * @brief 最简单的数据流管道示例
 *
 * 模拟一个传感器 -> 处理器 -> 记录器的流水线
 */

#include <scheduler/scheduler.hpp>
#include <scheduler/system/components.hpp>
#include <scheduler/world.hpp>

#include <chrono>
#include <cstdlib>
#include <iostream>
#include <thread>

using namespace talos::scheduler;
using namespace talos::scheduler::system;

// ============================================================================
// 数据类型定义
// ============================================================================

struct SensorData {
  int value = 0;
  std::chrono::steady_clock::time_point timestamp;
};

struct ProcessedData {
  int processed_value = 0;
  double average = 0.0;
};

// ============================================================================
// Topic 标签（类型安全）
// ============================================================================

struct SensorTopic {};
struct ProcessedTopic {};

// ============================================================================
// Main
// ============================================================================

int main() {
  std::cout << "=== Talos Scheduler Simple Pipeline Demo ===" << std::endl;

  // 创建世界与调度器
  World world;
  Scheduler scheduler(world);

  // 全局计数器（共享资源）
  auto &counter = world.emplace_resource<int>(0);

  // 1. 传感器系统：10Hz 定频产生数据
  scheduler.add_system<fixed_rate<10, -1, 0>>(
      "sensor",
      [](spsc_mut<SensorData, SensorTopic> output, res_mut<int> frame_count) {
        static int seq = 0;
        SensorData data;
        data.value = seq++;
        data.timestamp = std::chrono::steady_clock::now();

        output.write(data);
        (*frame_count)++;

        if (seq % 10 == 0) {
          std::cout << "[Sensor] Generated frame #" << seq << std::endl;
        }
      });

  // 2. 处理器系统：依赖触发，计算移动平均
  scheduler.add_system(
      "processor",
      [](spsc<SensorData, SensorTopic> input,
         spmc_mut<ProcessedData, ProcessedTopic> output, res<int> frame_count) {
        static double sum = 0.0;
        static int count = 0;

        auto data = input.read();
        if (!data)
          return;

        sum += data->value;
        count++;

        ProcessedData result;
        result.processed_value = data->value * 2;
        result.average = sum / count;

        output.write(result);

        if (count % 10 == 0) {
          std::cout << "[Processor] Processed #" << *frame_count
                    << ", avg=" << result.average << std::endl;
        }
      });

  // 3. 记录器系统：订阅广播输出
  scheduler.add_system("logger", [](spmc<ProcessedData, ProcessedTopic> input) {
    auto data = input.read();
    if (!data)
      return;

    // 静默记录，不频繁输出
  });

  // 4. 可视化系统：每 2 秒打印一次状态
  scheduler.add_system<fixed_rate<1, -1, 0>>(
      "monitor", [](res<int> frame_count) {
        static int last_count = 0;
        int current = *frame_count;
        int delta = current - last_count;
        last_count = current;

        std::cout << "[Monitor] Total frames: " << current
                  << " (rate: " << delta << " Hz)" << std::endl;
      });

  // 构建依赖图
  std::cout << "Building scheduler..." << std::endl;
  auto result = scheduler.build();
  if (!result) {
    std::cerr << "Build failed!" << std::endl;
    return 1;
  }

  // 打印执行信息
  std::cout << "\n=== Execution Graph ===" << std::endl;
  scheduler.print_mermaid_wake_chains();
  std::cout << std::endl;

  // 运行 3 秒后停止
  std::cout << "Running for 3 seconds..." << std::endl;
  std::thread stop_thread([&scheduler]() {
    std::this_thread::sleep_for(std::chrono::seconds(3));
    std::cout << "\nStopping scheduler..." << std::endl;
    scheduler.stop();
  });

  scheduler.run();
  stop_thread.join();

  // 打印统计
  std::cout << "\n=== Final Stats ===" << std::endl;
  scheduler.print_stats();

  std::cout << "\nDone!" << std::endl;
  return 0;
}
