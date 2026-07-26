#pragma once

#include <coroutine>
#include <queue>
#include <mutex>
#include <atomic>

namespace thcoro {
class Runtime;
namespace detail { extern thread_local Runtime* current_runtime; }
}

namespace thcoro {

// Async mutex - lock() returns an awaiter that suspends on contention.
//
// Usage:
//   co_await mutex.lock();
//   // critical section
//   mutex.unlock();
class AsyncMutex {
public:
    AsyncMutex() = default;
    AsyncMutex(const AsyncMutex&) = delete;
    AsyncMutex& operator=(const AsyncMutex&) = delete;

    struct LockAwaiter {
        AsyncMutex& mutex;

        bool await_ready() const noexcept;
        void await_suspend(std::coroutine_handle<> h);
        void await_resume() noexcept {}
    };

    LockAwaiter lock() { return LockAwaiter{*this}; }
    void unlock();

private:
    friend struct LockAwaiter;
    std::atomic<bool> locked_{false};
    std::queue<std::coroutine_handle<>> waiters_;
    std::mutex waiters_mutex_;
};

} // namespace thcoro
