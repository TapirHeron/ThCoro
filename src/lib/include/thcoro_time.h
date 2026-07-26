#pragma once

#include <chrono>
#include <coroutine>

namespace thcoro {
class Runtime;
namespace detail { extern thread_local Runtime* current_runtime; }
}


// Coroutine-aware sleep.  Posts a deadline to the runtime's shared timer
// heap; the awaiting coroutine is resumed when the deadline expires.

namespace thcoro::time {

struct SleepAwaitable {
    std::chrono::steady_clock::time_point deadline;

    bool await_ready() const noexcept {
        return std::chrono::steady_clock::now() >= deadline;
    }

    void await_suspend(std::coroutine_handle<> h);
    void await_resume() noexcept {}
};

inline SleepAwaitable sleep_for(std::chrono::nanoseconds dur) {
    return SleepAwaitable{std::chrono::steady_clock::now() + dur};
}

inline SleepAwaitable sleep_for(std::chrono::microseconds dur) { return sleep_for(std::chrono::nanoseconds(dur)); }
inline SleepAwaitable sleep_for(std::chrono::milliseconds dur) { return sleep_for(std::chrono::nanoseconds(dur)); }
inline SleepAwaitable sleep_for(std::chrono::seconds dur)      { return sleep_for(std::chrono::nanoseconds(dur)); }

inline SleepAwaitable sleep_until(std::chrono::steady_clock::time_point tp) {
    return SleepAwaitable{tp};
}

template<typename Rep, typename Period>
SleepAwaitable sleep(std::chrono::duration<Rep, Period> dur) {
    return sleep_for(dur);
}

} // namespace thcoro::time
