#pragma once

#include <coroutine>
#include <cstddef>
#include <cstdio>
#include <cerrno>
#include <string>
#include <thread>
#include <vector>
#include <mutex>
#include <condition_variable>
#include <functional>
#include <queue>
#include <atomic>
#include <memory>

namespace thcoro::io {

// Result of a non-blocking I/O operation dispatched to the thread pool.
struct IoResult {
    size_t bytes_transferred = 0;
    int error_code = 0;  // 0 = success, else errno
    bool ok() const noexcept { return error_code == 0; }
};

// ---- Internal thread pool for blocking I/O ----

namespace detail {
    class IoThreadPool;
    extern IoThreadPool* global_io_pool();
}

// Async file handle.  read()/write() return awaiters that suspend the
// calling coroutine and perform blocking I/O on a background pool.
// The coroutine is resumed on the runtime that was current at suspend.
class AsyncFile {
public:
    explicit AsyncFile(const std::string& path, const std::string& mode = "rb");
    ~AsyncFile();

    AsyncFile(const AsyncFile&) = delete;
    AsyncFile& operator=(const AsyncFile&) = delete;
    AsyncFile(AsyncFile&&) noexcept;
    AsyncFile& operator=(AsyncFile&&) noexcept;

    bool is_open() const noexcept { return file_ != nullptr; }

    struct ReadAwaiter {
        AsyncFile* self;
        void* buffer;
        size_t size;
        IoResult result;

        bool await_ready() const noexcept { return false; }

        void await_suspend(std::coroutine_handle<> h);
        IoResult await_resume() noexcept { return result; }
    };

    ReadAwaiter read(void* buffer, size_t size);

    struct WriteAwaiter {
        AsyncFile* self;
        const void* buffer;
        size_t size;
        IoResult result;

        bool await_ready() const noexcept { return false; }

        void await_suspend(std::coroutine_handle<> h);
        IoResult await_resume() noexcept { return result; }
    };

    WriteAwaiter write(const void* buffer, size_t size);

    void close();

private:
    friend struct ReadAwaiter;
    friend struct WriteAwaiter;
    FILE* file_ = nullptr;
};

} // namespace thcoro::io
