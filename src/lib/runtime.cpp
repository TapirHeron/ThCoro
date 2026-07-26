#include "runtime.h"
#include "task.h"
#include "join_handle.h"
#include <deque>
#include <thread>
#include <optional>
#include <algorithm>
#include <cassert>

namespace thcoro {
namespace detail {
    thread_local Runtime* current_runtime = nullptr;
    thread_local class Worker* current_worker = nullptr;
}


// Runtime::TimerEntry


struct Runtime::TimerEntry {
    std::chrono::steady_clock::time_point deadline;
    std::coroutine_handle<> handle;
    bool operator<(const TimerEntry& o) const { return deadline > o.deadline; }
};


// Worker


class Worker {
public:
    Worker(Runtime* rt, size_t id)
        : runtime_(rt), id_(id) {}

    Worker(const Worker&) = delete;
    Worker& operator=(const Worker&) = delete;

    void start() { thread_ = std::thread(&Worker::run, this); }

    void join() { if (thread_.joinable()) thread_.join(); }

    size_t id() const noexcept { return id_; }

    // ---- local deque (owner pushes/pops back; thieves pop front) ----

    void push_local(std::coroutine_handle<> h) {
        if (runtime_->single_worker()) {
            local_queue_.push_back(h);
        } else {
            std::lock_guard lk(local_mutex_);
            local_queue_.push_back(h);
        }
    }

    bool try_pop_local(std::coroutine_handle<>& out) {
        if (runtime_->single_worker()) {
            if (local_queue_.empty()) return false;
            out = local_queue_.back();
            local_queue_.pop_back();
            return true;
        } else {
            std::lock_guard lk(local_mutex_);
            if (local_queue_.empty()) return false;
            out = local_queue_.back();
            local_queue_.pop_back();
            return true;
        }
    }

    /// Steal one task from the *front* (FIFO for fairness).
    /// Uses try_lock to avoid deadlock between two stealers.
    bool try_steal(std::coroutine_handle<>& out) {
        if (runtime_->single_worker()) return false;
        std::unique_lock lk(local_mutex_, std::try_to_lock);
        if (!lk.owns_lock()) return false;
        if (local_queue_.empty()) return false;
        out = local_queue_.front();
        local_queue_.pop_front();
        return true;
    }

    size_t local_size() const noexcept {
        // approximate; fine for diagnostics
        return local_queue_.size();
    }

private:
    void run();
    bool try_pop_global(std::coroutine_handle<>& out);
    bool try_steal_from_others(std::coroutine_handle<>& out);

    Runtime* runtime_;
    size_t id_;
    std::thread thread_;
    std::deque<std::coroutine_handle<>> local_queue_;
    mutable std::mutex local_mutex_;
    std::mt19937 rng_{std::random_device{}()};
};


// Worker::run


void Worker::run() {
    detail::current_runtime = runtime_;
    detail::current_worker = this;

    while (!runtime_->stop_.load(std::memory_order_acquire)) {
        std::coroutine_handle<> task = nullptr;

        if (try_pop_local(task)) {
            task.resume();
            continue;
        }
        if (try_pop_global(task)) {
            task.resume();
            continue;
        }
        if (try_steal_from_others(task)) {
            task.resume();
            continue;
        }

        runtime_->process_timers();
        runtime_->process_destroy();

        // retry after timer processing
        if (try_pop_local(task)) { task.resume(); continue; }
        if (try_pop_global(task)) { task.resume(); continue; }

        if (runtime_->stop_.load(std::memory_order_acquire))
            break;

        auto deadline = runtime_->next_timer_deadline();
        {
            std::unique_lock lk(runtime_->wake_mutex_);
            if (deadline == std::chrono::steady_clock::time_point::max())
                runtime_->wake_cv_.wait(lk);
            else
                runtime_->wake_cv_.wait_until(lk, deadline);
        }
    }

    detail::current_worker = nullptr;
    detail::current_runtime = nullptr;
}

bool Worker::try_pop_global(std::coroutine_handle<>& out) {
    std::lock_guard lk(runtime_->global_queue_mutex_);
    if (runtime_->global_queue_.empty()) return false;
    out = runtime_->global_queue_.back();
    runtime_->global_queue_.pop_back();
    return true;
}

bool Worker::try_steal_from_others(std::coroutine_handle<>& out) {
    if (runtime_->single_worker()) return false;
    const auto n = runtime_->workers_.size();
    if (n <= 1) return false;

    std::uniform_int_distribution<size_t> dist(0, n - 1);
    size_t start = dist(rng_);
    for (size_t i = 0; i < n; ++i) {
        size_t idx = (start + i) % n;
        Worker& victim = *runtime_->workers_[idx];
        if (&victim == this) continue;
        if (victim.try_steal(out)) return true;
    }
    return false;
}


// Runtime


Runtime::Runtime(Config config) {
    size_t n = config.worker_count;
    if (n == 0) n = std::thread::hardware_concurrency();
    if (n == 0) n = 1;
    workers_.reserve(n);
    for (size_t i = 0; i < n; ++i) {
        auto w = std::make_unique<Worker>(this, i);
        w->start();
        workers_.push_back(std::move(w));
    }
}

Runtime::~Runtime() {
    stop_.store(true, std::memory_order_release);
    wake_all();
    for (auto& w : workers_) w->join();
    process_destroy();
}

size_t Runtime::worker_count() const noexcept { return workers_.size(); }
bool Runtime::single_worker() const noexcept { return workers_.size() == 1; }
void Runtime::wake_all() { wake_cv_.notify_all(); }

void Runtime::schedule(std::coroutine_handle<> h) {
    if (detail::current_worker)
        detail::current_worker->push_local(h);
    else
        schedule_global(h);
}

void Runtime::schedule_global(std::coroutine_handle<> h) {
    {
        std::lock_guard lk(global_queue_mutex_);
        global_queue_.push_back(h);
    }
    wake_cv_.notify_one();
}

void Runtime::add_timer(std::chrono::steady_clock::time_point deadline,
                        std::coroutine_handle<> h) {
    {
        std::lock_guard lk(timer_mutex_);
        timer_queue_.push(TimerEntry{deadline, h});
    }
    wake_cv_.notify_one();
}

void Runtime::schedule_destroy(std::coroutine_handle<> h) {
    std::lock_guard lk(destroy_mutex_);
    destroy_queue_.push_back(h);
}

void Runtime::process_timers() {
    std::lock_guard lk(timer_mutex_);
    auto now = std::chrono::steady_clock::now();
    while (!timer_queue_.empty() && timer_queue_.top().deadline <= now) {
        schedule(timer_queue_.top().handle);
        timer_queue_.pop();
    }
}

void Runtime::process_destroy() {
    std::lock_guard lk(destroy_mutex_);
    for (auto h : destroy_queue_) h.destroy();
    destroy_queue_.clear();
}

std::chrono::steady_clock::time_point Runtime::next_timer_deadline() const {
    std::lock_guard lk(timer_mutex_);
    if (timer_queue_.empty())
        return std::chrono::steady_clock::time_point::max();
    return timer_queue_.top().deadline;
}


// Spawn completion callback


template<typename T>
void spawn_complete_cb(void* data) {
    auto* ctx = static_cast<SpawnContext<T>*>(data);
    auto& p = ctx->handle.promise();

    if constexpr (!std::is_void_v<T>)
        ctx->state->value = std::move(p.value_);
    if (p.exception_) {
        ctx->state->exception = p.exception_;
        ctx->state->has_exception = true;
    }
    ctx->state->ready.store(true, std::memory_order_release);

    auto waiter = ctx->state->awaiter;
    ctx->state->awaiter = nullptr;
    if (waiter)
        ctx->runtime->schedule(waiter);

    ctx->runtime->schedule_destroy(ctx->handle);
    delete ctx;
}

template void spawn_complete_cb<void>(void*);
template void spawn_complete_cb<int>(void*);
template void spawn_complete_cb<long>(void*);
template void spawn_complete_cb<double>(void*);
template void spawn_complete_cb<unsigned>(void*);


// block_on


struct BlockOnContext {
    bool* completed;
    std::exception_ptr* root_exception;
    std::exception_ptr* promise_exception;
    std::condition_variable* cv;
};

static void block_on_complete_cb(void* data) {
    auto* ctx = static_cast<BlockOnContext*>(data);
    *ctx->completed = true;
    if (*ctx->promise_exception)
        *ctx->root_exception = *ctx->promise_exception;
    ctx->cv->notify_one();
}

void Runtime::block_on(Task<void> task) {
    bool completed = false;
    std::exception_ptr root_exception;

    auto handle = task.take_handle();

    BlockOnContext ctx{&completed, &root_exception,
                       &handle.promise().exception_, &completion_cv_};
    handle.promise().on_complete_cb_ = &block_on_complete_cb;
    handle.promise().on_complete_data_ = &ctx;

    schedule_global(handle);
    wake_all();

    {
        std::unique_lock lk(completion_mutex_);
        completion_cv_.wait(lk, [&] { return completed; });
    }

    stop_.store(true, std::memory_order_release);
    wake_all();
    for (auto& w : workers_) w->join();

    process_destroy();
    handle.destroy();

    if (root_exception)
        std::rethrow_exception(root_exception);
}

} // namespace thcoro
