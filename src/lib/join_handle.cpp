#include "join_handle.h"

namespace thcoro {

// ---- Primary template ----

template<typename T>
JoinHandle<T>::JoinHandle(std::shared_ptr<SharedState> state)
    : state_(std::move(state)) {}

template<typename T>
JoinHandle<T>::JoinHandle(JoinHandle&& other) noexcept
    : state_(std::move(other.state_)) {}

template<typename T>
JoinHandle<T>& JoinHandle<T>::operator=(JoinHandle&& other) noexcept {
    if (this != &other)
        state_ = std::move(other.state_);
    return *this;
}

template<typename T>
bool JoinHandle<T>::await_ready() const noexcept {
    return state_->ready.load(std::memory_order_acquire);
}

template<typename T>
bool JoinHandle<T>::await_suspend(std::coroutine_handle<> h) noexcept {
    state_->awaiter = h;
    if (state_->ready.load(std::memory_order_acquire)) {
        state_->awaiter = nullptr;
        return false;
    }
    return true;
}

template<typename T>
T JoinHandle<T>::await_resume() {
    if (state_->has_exception)
        std::rethrow_exception(state_->exception);
    return std::move(*state_->value);
}

// ---- void specialization ----

JoinHandle<void>::JoinHandle(std::shared_ptr<SharedState> state)
    : state_(std::move(state)) {}

JoinHandle<void>::JoinHandle(JoinHandle&& other) noexcept
    : state_(std::move(other.state_)) {}

JoinHandle<void>& JoinHandle<void>::operator=(JoinHandle&& other) noexcept {
    if (this != &other)
        state_ = std::move(other.state_);
    return *this;
}

bool JoinHandle<void>::await_ready() const noexcept {
    return state_->ready.load(std::memory_order_acquire);
}

bool JoinHandle<void>::await_suspend(std::coroutine_handle<> h) noexcept {
    state_->awaiter = h;
    if (state_->ready.load(std::memory_order_acquire)) {
        state_->awaiter = nullptr;
        return false;
    }
    return true;
}

void JoinHandle<void>::await_resume() {
    if (state_->has_exception)
        std::rethrow_exception(state_->exception);
}

// ---- explicit instantiations ----

template class JoinHandle<int>;
template class JoinHandle<void>;
template class JoinHandle<long>;
template class JoinHandle<double>;
template class JoinHandle<unsigned>;

} // namespace thcoro
