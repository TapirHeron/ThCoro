#include "thcoro_mutex.h"
#include "runtime.h"

namespace thcoro {

bool AsyncMutex::LockAwaiter::await_ready() const noexcept {
    return !mutex.locked_.exchange(true, std::memory_order_acquire);
}

void AsyncMutex::LockAwaiter::await_suspend(std::coroutine_handle<> h) {
    std::lock_guard lk(mutex.waiters_mutex_);
    mutex.waiters_.push(h);
}

void AsyncMutex::unlock() {
    std::coroutine_handle<> next = nullptr;
    {
        std::lock_guard lk(waiters_mutex_);
        if (!waiters_.empty()) {
            next = waiters_.front();
            waiters_.pop();
        }
    }
    if (next) {
        detail::current_runtime->schedule(next);
    } else {
        locked_.store(false, std::memory_order_release);
    }
}

} // namespace thcoro
