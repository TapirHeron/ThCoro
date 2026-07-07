#include "task.h"
#include "runtime.h"
#include <thread>
#include <optional>

namespace thcoro {

namespace detail {
    thread_local Runtime* current_runtime = nullptr;
}

// Context for block_on completion callback
struct BlockOnContext {
    bool* completed;
    std::exception_ptr* root_exception;
    std::exception_ptr* promise_exception;
};

static void block_on_complete_cb(void* data) {
    auto* ctx = static_cast<BlockOnContext*>(data);
    *ctx->completed = true;
    if (*ctx->promise_exception) {
        *ctx->root_exception = *ctx->promise_exception;
    }
}

Runtime::Runtime() = default;

Runtime::~Runtime() {
    process_destroy();
}

void Runtime::schedule(std::coroutine_handle<> h) {
    std::lock_guard lk(queue_mutex_);
    ready_queue_.push_back(h);
}

void Runtime::add_timer(std::chrono::steady_clock::time_point deadline, std::coroutine_handle<> h) {
    std::lock_guard lk(timer_mutex_);
    timer_queue_.push({deadline, h});
}

void Runtime::schedule_destroy(std::coroutine_handle<> h) {
    std::lock_guard lk(destroy_mutex_);
    destroy_queue_.push_back(h);
}

void Runtime::process_timers() {
    std::lock_guard lk(timer_mutex_);
    auto now = std::chrono::steady_clock::now();
    while (!timer_queue_.empty() && timer_queue_.top().deadline <= now) {
        ready_queue_.push_back(timer_queue_.top().handle);
        timer_queue_.pop();
    }
}

void Runtime::process_destroy() {
    std::lock_guard lk(destroy_mutex_);
    for (auto h : destroy_queue_) {
        h.destroy();
    }
    destroy_queue_.clear();
}

void Runtime::block_on(Task<void> task) {
    bool completed = false;
    std::exception_ptr root_exception;

    auto handle = task.take_handle();

    BlockOnContext ctx{&completed, &root_exception, &handle.promise().exception_};
    handle.promise().on_complete_cb_ = &block_on_complete_cb;
    handle.promise().on_complete_data_ = &ctx;

    schedule(handle);

    detail::current_runtime = this;

    while (!completed) {
        process_timers();
        process_destroy();

        std::coroutine_handle<> next = nullptr;
        {
            std::lock_guard lk(queue_mutex_);
            if (!ready_queue_.empty()) {
                next = ready_queue_.back();
                ready_queue_.pop_back();
            }
        }

        if (next) {
            next.resume();
        } else {
            std::optional<std::chrono::steady_clock::time_point> next_deadline;
            {
                std::lock_guard lk(timer_mutex_);
                if (!timer_queue_.empty()) {
                    next_deadline = timer_queue_.top().deadline;
                }
            }

            if (next_deadline) {
                std::this_thread::sleep_until(*next_deadline);
            }
        }
    }

    detail::current_runtime = nullptr;

    process_destroy();
    handle.destroy();

    if (root_exception) {
        std::rethrow_exception(root_exception);
    }
}

} // namespace thcoro
