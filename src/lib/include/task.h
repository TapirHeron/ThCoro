#pragma once

#include <coroutine>
#include <exception>
#include <optional>


// Lazy coroutine task.  Initial suspend so the caller decides when to
// drive it.  FinalAwaiter fires the on_complete callback and (iff the
// task was co_awaited) symmetric-transfers to the continuation.

namespace thcoro {

// Callback type for completion notification
using on_complete_fn = void(*)(void*);

namespace detail {
    struct FinalAwaiter {
        bool await_ready() const noexcept { return false; }

        template<typename Promise>
        std::coroutine_handle<> await_suspend(std::coroutine_handle<Promise> h) noexcept {
            auto& p = h.promise();
            if (p.on_complete_cb_) {
                p.on_complete_cb_(p.on_complete_data_);
            }
            if (p.continuation_) {
                return p.continuation_;
            }
            return std::noop_coroutine();
        }

        void await_resume() noexcept {}
    };
}

template<typename T>
class Task {
public:
    struct promise_type {
        std::optional<T> value_;
        std::exception_ptr exception_;
        std::coroutine_handle<> continuation_{nullptr};
        on_complete_fn on_complete_cb_{nullptr};
        void* on_complete_data_{nullptr};

        Task get_return_object() {
            return Task{std::coroutine_handle<promise_type>::from_promise(*this)};
        }

        std::suspend_always initial_suspend() noexcept { return {}; }

        auto final_suspend() noexcept {
            return detail::FinalAwaiter{};
        }

        template<typename U>
            requires std::convertible_to<U, T>
        void return_value(U&& value) {
            value_.emplace(std::forward<U>(value));
        }

        void unhandled_exception() noexcept {
            exception_ = std::current_exception();
        }
    };

    Task() noexcept : handle_(nullptr) {}
    explicit Task(std::coroutine_handle<promise_type> h) : handle_(h) {}

    Task(const Task&) = delete;
    Task& operator=(const Task&) = delete;

    Task(Task&& other) noexcept : handle_(other.handle_) {
        other.handle_ = nullptr;
    }

    Task& operator=(Task&& other) noexcept {
        if (this != &other) {
            if (handle_) handle_.destroy();
            handle_ = other.handle_;
            other.handle_ = nullptr;
        }
        return *this;
    }

    ~Task() {
        if (handle_) handle_.destroy();
    }

    std::coroutine_handle<promise_type> take_handle() noexcept {
        auto h = handle_;
        handle_ = nullptr;
        return h;
    }

    bool await_ready() const noexcept {
        return handle_ && handle_.done();
    }

    std::coroutine_handle<> await_suspend(std::coroutine_handle<> caller) noexcept {
        handle_.promise().continuation_ = caller;
        return handle_;
    }

    T await_resume() {
        auto& p = handle_.promise();
        if (p.exception_) {
            std::rethrow_exception(p.exception_);
        }
        return std::move(*p.value_);
    }

    std::coroutine_handle<promise_type> handle() const noexcept { return handle_; }
    explicit operator bool() const noexcept { return handle_ != nullptr; }

private:
    std::coroutine_handle<promise_type> handle_;
};

template<>
class Task<void> {
public:
    struct promise_type {
        std::exception_ptr exception_;
        std::coroutine_handle<> continuation_{nullptr};
        on_complete_fn on_complete_cb_{nullptr};
        void* on_complete_data_{nullptr};

        Task get_return_object() {
            return Task{std::coroutine_handle<promise_type>::from_promise(*this)};
        }

        std::suspend_always initial_suspend() noexcept { return {}; }

        auto final_suspend() noexcept {
            return detail::FinalAwaiter{};
        }

        void return_void() noexcept {}

        void unhandled_exception() noexcept {
            exception_ = std::current_exception();
        }
    };

    Task() noexcept : handle_(nullptr) {}
    explicit Task(std::coroutine_handle<promise_type> h) : handle_(h) {}

    Task(const Task&) = delete;
    Task& operator=(const Task&) = delete;

    Task(Task&& other) noexcept : handle_(other.handle_) {
        other.handle_ = nullptr;
    }

    Task& operator=(Task&& other) noexcept {
        if (this != &other) {
            if (handle_) handle_.destroy();
            handle_ = other.handle_;
            other.handle_ = nullptr;
        }
        return *this;
    }

    ~Task() {
        if (handle_) handle_.destroy();
    }

    std::coroutine_handle<promise_type> take_handle() noexcept {
        auto h = handle_;
        handle_ = nullptr;
        return h;
    }

    bool await_ready() const noexcept {
        return handle_ && handle_.done();
    }

    std::coroutine_handle<> await_suspend(std::coroutine_handle<> caller) noexcept {
        handle_.promise().continuation_ = caller;
        return handle_;
    }

    void await_resume() {
        auto& p = handle_.promise();
        if (p.exception_) {
            std::rethrow_exception(p.exception_);
        }
    }

    std::coroutine_handle<promise_type> handle() const noexcept { return handle_; }
    explicit operator bool() const noexcept { return handle_ != nullptr; }

private:
    std::coroutine_handle<promise_type> handle_;
};

} // namespace thcoro
