#include "thcoro_io.h"
#include "runtime.h"

namespace thcoro::io {


// Simple thread-pool for background blocking I/O


namespace detail {

class IoThreadPool {
public:
    static IoThreadPool& instance() {
        static IoThreadPool pool;
        return pool;
    }

    void submit(std::function<void()> work) {
        {
            std::lock_guard lk(mutex_);
            queue_.push(std::move(work));
        }
        cv_.notify_one();
    }

    ~IoThreadPool() {
        {
            std::lock_guard lk(mutex_);
            stop_ = true;
        }
        cv_.notify_all();
        for (auto& t : threads_)
            if (t.joinable()) t.join();
    }

private:
    IoThreadPool() {
        size_t n = std::thread::hardware_concurrency();
        if (n < 2) n = 2;
        for (size_t i = 0; i < n; ++i) {
            threads_.emplace_back([this] {
                while (true) {
                    std::function<void()> work;
                    {
                        std::unique_lock lk(mutex_);
                        cv_.wait(lk, [this] { return stop_ || !queue_.empty(); });
                        if (stop_ && queue_.empty()) return;
                        work = std::move(queue_.front());
                        queue_.pop();
                    }
                    work();
                }
            });
        }
    }

    std::vector<std::thread> threads_;
    std::queue<std::function<void()>> queue_;
    std::mutex mutex_;
    std::condition_variable cv_;
    bool stop_ = false;
};

IoThreadPool* global_io_pool() {
    return &IoThreadPool::instance();
}

} // namespace detail


// AsyncFile


AsyncFile::AsyncFile(const std::string& path, const std::string& mode) {
    file_ = fopen(path.c_str(), mode.c_str());
}

AsyncFile::~AsyncFile() {
    close();
}

AsyncFile::AsyncFile(AsyncFile&& other) noexcept : file_(other.file_) {
    other.file_ = nullptr;
}

AsyncFile& AsyncFile::operator=(AsyncFile&& other) noexcept {
    if (this != &other) {
        close();
        file_ = other.file_;
        other.file_ = nullptr;
    }
    return *this;
}

void AsyncFile::close() {
    if (file_) {
        fclose(file_);
        file_ = nullptr;
    }
}

AsyncFile::ReadAwaiter AsyncFile::read(void* buffer, size_t size) {
    return ReadAwaiter{this, buffer, size, {}};
}

AsyncFile::WriteAwaiter AsyncFile::write(const void* buffer, size_t size) {
    return WriteAwaiter{this, buffer, size, {}};
}

void AsyncFile::ReadAwaiter::await_suspend(std::coroutine_handle<> h) {
    // Capture what we need before the I/O thread runs
    FILE* f = self->file_;
    void* buf = buffer;
    size_t sz = size;
    IoResult* res = &result;
    auto* rt = thcoro::detail::current_runtime;

    detail::global_io_pool()->submit([f, buf, sz, res, h, rt]() {
        res->bytes_transferred = fread(buf, 1, sz, f);
        if (res->bytes_transferred == 0 && ferror(f))
            res->error_code = errno;
        // Schedule the awaiting coroutine back onto the runtime
        if (rt)
            rt->schedule_global(h);
    });
}

void AsyncFile::WriteAwaiter::await_suspend(std::coroutine_handle<> h) {
    FILE* f = self->file_;
    const void* buf = buffer;
    size_t sz = size;
    IoResult* res = &result;
    auto* rt = thcoro::detail::current_runtime;

    detail::global_io_pool()->submit([f, buf, sz, res, h, rt]() {
        res->bytes_transferred = fwrite(buf, 1, sz, f);
        if (res->bytes_transferred == 0 && ferror(f))
            res->error_code = errno;
        if (rt)
            rt->schedule_global(h);
    });
}

} // namespace thcoro::io
