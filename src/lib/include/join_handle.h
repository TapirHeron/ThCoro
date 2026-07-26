#pragma once

#include <coroutine>
#include <memory>
#include <optional>
#include <exception>
#include <atomic>

namespace thcoro {

template<typename T>
class JoinHandle {
public:
    struct SharedState {
        std::optional<T> value;
        std::exception_ptr exception;
        std::coroutine_handle<> awaiter{nullptr};
        std::atomic<bool> ready{false};
        bool has_exception{false};
    };

    explicit JoinHandle(std::shared_ptr<SharedState> state);
    JoinHandle() = default;
    JoinHandle(const JoinHandle&) = delete;
    JoinHandle& operator=(const JoinHandle&) = delete;
    JoinHandle(JoinHandle&& other) noexcept;
    JoinHandle& operator=(JoinHandle&& other) noexcept;

    bool await_ready() const noexcept;
    bool await_suspend(std::coroutine_handle<> h) noexcept;
    T await_resume();

private:
    std::shared_ptr<SharedState> state_;
};

template<>
class JoinHandle<void> {
public:
    struct SharedState {
        std::exception_ptr exception;
        std::coroutine_handle<> awaiter{nullptr};
        std::atomic<bool> ready{false};
        bool has_exception{false};
    };

    explicit JoinHandle(std::shared_ptr<SharedState> state);
    JoinHandle() = default;
    JoinHandle(const JoinHandle&) = delete;
    JoinHandle& operator=(const JoinHandle&) = delete;
    JoinHandle(JoinHandle&& other) noexcept;
    JoinHandle& operator=(JoinHandle&& other) noexcept;

    bool await_ready() const noexcept;
    bool await_suspend(std::coroutine_handle<> h) noexcept;
    void await_resume();

private:
    std::shared_ptr<SharedState> state_;
};

} // namespace thcoro
