#include "thcoro_time.h"
#include "runtime.h"

namespace thcoro::time {

void SleepAwaitable::await_suspend(std::coroutine_handle<> h) {
    detail::current_runtime->add_timer(deadline, std::move(h));
}

} // namespace thcoro::time
