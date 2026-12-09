#include "clerk/clerk.h"

#include <chrono>
#include <condition_variable>
#include <cstdio>
#include <format>
#include <mutex>
#include <print>
#include <queue>
#include <signal.h>
#include <string>
#include <thread>
#include <vector>

using Clock = std::chrono::steady_clock;

struct ThreadStat
{
	std::chrono::milliseconds elapsed{0};
	long long okOps = 0;     // 成功完成的 Put+Get 对数
	long long failedOps = 0; // 失败计数（按你的 API 补）
};

// ---- 线程安全日志队列 ----
namespace logq
{
std::mutex mtx;
std::condition_variable cv;
std::queue<std::string> q;
bool done = false;

void push(std::string msg)
{
	{
		std::lock_guard lk(mtx);
		q.push(std::move(msg));
	}
	cv.notify_one();
}

// 返回 false 表示已排空且生产者结束，消费者应退出
bool pop(std::string &out)
{
	std::unique_lock lk(mtx);
	cv.wait(lk, [] { return done || !q.empty(); });
	if (q.empty() && done)
		return false;
	out = std::move(q.front());
	q.pop();
	return true;
}

void finish()
{
	{
		std::lock_guard lk(mtx);
		done = true;
	}
	cv.notify_all();
}
} // namespace logq

void worker(int threadId, int count, ThreadStat &stat)
{
	mraft::Clerk client;
	client.Init("test.conf");

	std::string key = "key_" + std::to_string(threadId);

	auto start = Clock::now();

	for (int i = 0; i < count; ++i)
	{
		client.Put(key, std::to_string(i));  // 返回 void
		std::string value = client.Get(key); // 返回 std::string

		// 失败判定：按 clerk.h 语义调整。若 Get 失败返回空串或特定哨兵值：
		if (!value.empty())
			++stat.okOps;
		else
			++stat.failedOps;

		logq::push(std::format("threadId:{}, key:{}, value:{}\n", threadId, key, value));
	}

	auto end = Clock::now();
	stat.elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(end - start);
}

int main()
{
	::signal(SIGPIPE, SIG_IGN);

	constexpr int threadNum = 100;
	constexpr int countPerThread = 100;

	std::vector<std::jthread> threads;
	std::vector<ThreadStat> stats(threadNum);

	// ---- 消费者先启动，避免队列积压 ----
	std::jthread consumer(
	    []
	    {
		    std::string msg;
		    while (logq::pop(msg))
		    {
			    std::print("{}", msg); // 正确：msg 作为参数而非格式串
		    }
	    });

	auto benchStart = Clock::now();

	for (int i = 0; i < threadNum; ++i)
	{
		threads.emplace_back(worker, i, countPerThread, std::ref(stats[i]));
	}

	// join 所有 worker（jthread 析构即 join；clear 会逐个析构）
	threads.clear();

	auto benchEnd = Clock::now();

	// 通知消费者：没有更多日志了，排空后退出
	logq::finish();
	consumer.join(); // 等消费者真正退出，之后 stdout 只有主线程在用

	// ---- 统计 ----
	double totalSeconds = std::chrono::duration<double>(benchEnd - benchStart).count();

	long long totalPairs = 0;  // Put+Get 对
	long long totalFailed = 0; // 失败数
	for (const auto &s : stats)
	{
		totalPairs += s.okOps;
		totalFailed += s.failedOps;
	}

	// 计划操作数（用于吞吐分母；失败也算"尝试"）
	const long long plannedPairs = static_cast<long long>(threadNum) * countPerThread;
	const long long totalRpcs = plannedPairs * 2; // 每对一个 Put + 一个 Get

	double throughput = totalSeconds > 0 ? plannedPairs / totalSeconds : 0.0;
	double rpcThroughput = totalSeconds > 0 ? totalRpcs / totalSeconds : 0.0;
	double avgLatencyMs = plannedPairs > 0 ? totalSeconds * 1000.0 / plannedPairs : 0.0;

	std::chrono::milliseconds longest{0};
	for (const auto &s : stats)
		if (s.elapsed > longest)
			longest = s.elapsed;

	std::print("\n========== Raft Benchmark ==========\n");
	std::print("Threads              : {}\n", threadNum);
	std::print("Requests/thread      : {}\n", countPerThread);
	std::print("Planned Put+Get pairs: {}\n", plannedPairs);
	std::print("Successful pairs     : {}\n", totalPairs);
	std::print("Failed ops           : {}\n", totalFailed);
	std::print("Total RPCs (planned) : {}\n", totalRpcs);
	std::print("Elapsed              : {:.3f} s\n", totalSeconds);
	std::print("Throughput (pairs/s): {:.2f}\n", throughput);
	std::print("Throughput (RPC/s)  : {:.2f}\n", rpcThroughput);
	std::print("Avg latency (ms/pair): {:.4f}\n", avgLatencyMs);
	std::print("Longest thread time  : {} ms\n", longest.count());
	std::print("====================================\n");

	std::print("Throughput (pairs/s) : {:.2f}\n", throughput);           // 事务对
	std::print("Throughput (QPS, attempted) : {:.2f}\n", rpcThroughput); // 尝试 QPS
	std::print("Throughput (QPS, successful): {:.2f}\n",
	    totalSeconds > 0 ? totalPairs * 2 / totalSeconds : 0.0); // 成功 QPS
	std::print("Avg latency (ms/pair): {:.4f}\n", avgLatencyMs);
	std::print("Avg latency (ms/RPC) : {:.4f}\n",
	    plannedPairs > 0 ? totalSeconds * 1000.0 / (plannedPairs * 2) : 0.0);
	std::print("====================================\n");


	return 0;
}