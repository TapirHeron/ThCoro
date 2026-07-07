#pragma once

#include <chrono>
#include <coroutine>
#include "runtime.h"

namespace thcoro::time {

struct SleepAwaitable {
    std::chrono::steady_clock::time_point deadline;

    bool await_ready() const noexcept {
        return std::chrono::steady_clock::now() >= deadline;
    }

    void await_suspend(std::coroutine_handle<> h) {
        detail::current_runtime->add_timer(deadline, h);
    }

    void await_resume() noexcept {}
};

inline SleepAwaitable sleep_for(std::chrono::steady_clock::duration dur) {
    return SleepAwaitable{std::chrono::steady_clock::now() + dur};
}

inline SleepAwaitable sleep_until(std::chrono::steady_clock::time_point tp) {
    return SleepAwaitable{tp};
}

inline SleepAwaitable sleep(std::chrono::steady_clock::duration dur) {
    return sleep_for(dur);
}

} // namespace thcoro::time
