#pragma once

#include <queue>
#include <vector>
#include <mutex>
#include <chrono>
#include <coroutine>
#include <memory>
#include <optional>

namespace thcoro {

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

class Runtime {
public:
    Runtime();
    ~Runtime();

    Runtime(const Runtime&) = delete;
    Runtime& operator=(const Runtime&) = delete;
    Runtime(Runtime&&) = delete;
    Runtime& operator=(Runtime&&) = delete;

    void block_on(Task<void> task);

    template<typename F>
    auto spawn(F&& func);

    void schedule(std::coroutine_handle<> h);
    void add_timer(std::chrono::steady_clock::time_point deadline, std::coroutine_handle<> h);
    void schedule_destroy(std::coroutine_handle<> h);

private:
    void process_timers();
    void process_destroy();

    std::vector<std::coroutine_handle<>> ready_queue_;
    std::mutex queue_mutex_;

    struct TimerEntry {
        std::chrono::steady_clock::time_point deadline;
        std::coroutine_handle<> handle;
        bool operator<(const TimerEntry& o) const { return deadline > o.deadline; }
    };
    std::priority_queue<TimerEntry> timer_queue_;
    std::mutex timer_mutex_;

    std::vector<std::coroutine_handle<>> destroy_queue_;
    std::mutex destroy_mutex_;
};

template<typename T>
struct SpawnContext {
    Runtime* runtime;
    std::coroutine_handle<typename Task<T>::promise_type> handle;
    std::shared_ptr<typename JoinHandle<T>::SharedState> state;
};

template<typename T>
inline void spawn_complete_cb(void* data) {
    auto* ctx = static_cast<SpawnContext<T>*>(data);
    auto& p = ctx->handle.promise();

    if constexpr (!std::is_void_v<T>) {
        ctx->state->value = std::move(p.value_);
    }
    if (p.exception_) {
        ctx->state->exception = p.exception_;
        ctx->state->has_exception = true;
    }
    ctx->state->ready.store(true, std::memory_order_release);

    auto waiter = ctx->state->awaiter;
    ctx->state->awaiter = nullptr;
    if (waiter) {
        ctx->runtime->schedule(waiter);
    }

    ctx->runtime->schedule_destroy(ctx->handle);

    delete ctx;
}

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

    return JoinHandle<T>(state);
}

namespace detail { extern thread_local Runtime* current_runtime; }

// Free-function spawn using current thread's runtime
template<typename F>
auto spawn(F&& func) {
    return detail::current_runtime->spawn(std::forward<F>(func));
}

} // namespace thcoro
