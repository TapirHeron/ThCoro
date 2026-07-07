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

    explicit JoinHandle(std::shared_ptr<SharedState> state) : state_(std::move(state)) {}

    JoinHandle(const JoinHandle&) = delete;
    JoinHandle& operator=(const JoinHandle&) = delete;

    JoinHandle(JoinHandle&&) = default;
    JoinHandle& operator=(JoinHandle&&) = default;

    bool await_ready() const noexcept {
        return state_->ready.load(std::memory_order_acquire);
    }

    bool await_suspend(std::coroutine_handle<> h) noexcept {
        state_->awaiter = h;
        if (state_->ready.load(std::memory_order_acquire)) {
            state_->awaiter = nullptr;
            return false;
        }
        return true;
    }

    T await_resume() {
        if (state_->has_exception) {
            std::rethrow_exception(state_->exception);
        }
        return std::move(*state_->value);
    }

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

    explicit JoinHandle(std::shared_ptr<SharedState> state) : state_(std::move(state)) {}

    JoinHandle(const JoinHandle&) = delete;
    JoinHandle& operator=(const JoinHandle&) = delete;

    JoinHandle(JoinHandle&&) = default;
    JoinHandle& operator=(JoinHandle&&) = default;

    bool await_ready() const noexcept {
        return state_->ready.load(std::memory_order_acquire);
    }

    bool await_suspend(std::coroutine_handle<> h) noexcept {
        state_->awaiter = h;
        if (state_->ready.load(std::memory_order_acquire)) {
            state_->awaiter = nullptr;
            return false;
        }
        return true;
    }

    void await_resume() {
        if (state_->has_exception) {
            std::rethrow_exception(state_->exception);
        }
    }

private:
    std::shared_ptr<SharedState> state_;
};

} // namespace thcoro
