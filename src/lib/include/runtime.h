#pragma once

#include <queue>
#include <vector>
#include <mutex>
#include <chrono>
#include <coroutine>
#include <memory>
#include <optional>
#include <thread>
#include <atomic>
#include <condition_variable>
#include <random>

namespace thcoro {

// m:n work-stealing runtime.  N worker threads each own a local deque;
// a shared global queue catches cross-thread submissions.  Workers
// steal from siblings when idle.  Single-worker mode elides local locks.

template<typename T> class Task;
template<typename T> class JoinHandle;

template<typename TaskType>
struct task_value_type;

template<typename T>
struct task_value_type<Task<T>> {
    using type = T;
};

template<>
struct task_value_type<Task<void>> {
    using type = void;
};

struct RuntimeConfig {
    size_t worker_count = 0;  // 0 = std::thread::hardware_concurrency()
};

// Per-worker: local LIFO deque (owner back, thieves front).
// Internal — defined in runtime.cpp.
class Runtime {
public:
    // Number of worker threads.  0 = hardware_concurrency.
    using Config = RuntimeConfig;

    explicit Runtime(Config config = RuntimeConfig{});
    ~Runtime();

    Runtime(const Runtime&) = delete;
    Runtime& operator=(const Runtime&) = delete;
    Runtime(Runtime&&) = delete;
    Runtime& operator=(Runtime&&) = delete;

    void block_on(Task<void> task);

    template<typename F>
    auto spawn(F&& func);

    // Push to current worker's local deque, or global queue if no worker.
    void schedule(std::coroutine_handle<> h);
    void schedule_global(std::coroutine_handle<> h);
    void add_timer(std::chrono::steady_clock::time_point deadline,
                   std::coroutine_handle<> h);
    void schedule_destroy(std::coroutine_handle<> h);

    size_t worker_count() const noexcept;
    bool single_worker() const noexcept;
    void wake_all();

private:
    friend class Worker;

    struct TimerEntry;
    void process_timers();
    void process_destroy();
    std::chrono::steady_clock::time_point next_timer_deadline() const;

    // ---- shared state ----
    std::vector<std::coroutine_handle<>> global_queue_;
    std::mutex global_queue_mutex_;

    std::priority_queue<TimerEntry> timer_queue_;
    mutable std::mutex timer_mutex_;

    std::vector<std::coroutine_handle<>> destroy_queue_;
    std::mutex destroy_mutex_;

    std::vector<std::unique_ptr<class Worker>> workers_;

    std::atomic<bool> stop_{false};

    // parking / wakeup
    std::mutex wake_mutex_;
    std::condition_variable wake_cv_;

    // block_on synchronisation
    std::mutex completion_mutex_;
    std::condition_variable completion_cv_;
};

// ---- spawn template (must stay in header) ----

template<typename T>
struct SpawnContext {
    Runtime* runtime;
    std::coroutine_handle<typename Task<T>::promise_type> handle;
    std::shared_ptr<typename JoinHandle<T>::SharedState> state;
};

template<typename T>
void spawn_complete_cb(void* data);

template<typename F>
auto Runtime::spawn(F&& func) {
    using TaskType = std::invoke_result_t<F>;
    using T = typename task_value_type<TaskType>::type;

    auto task = func();
    auto handle = task.take_handle();

    auto state = std::make_shared<typename JoinHandle<T>::SharedState>();

    auto* ctx = new SpawnContext<T>{this, handle, state};
    handle.promise().on_complete_cb_ = &spawn_complete_cb<T>;
    handle.promise().on_complete_data_ = ctx;

    schedule(handle);

    return JoinHandle<T>(std::move(state));
}

namespace detail {
    extern thread_local Runtime* current_runtime;
    extern thread_local class Worker* current_worker;
}

// Free-function spawn (uses thread-local current runtime).
template<typename F>
auto spawn(F&& func) {
    return detail::current_runtime->spawn(std::forward<F>(func));
}

} // namespace thcoro
