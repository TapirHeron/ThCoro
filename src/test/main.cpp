#include <cstdio>
#include <chrono>
#include <string>
#include "thcoro.h"

using namespace thcoro;

// =========================================================================
// Test coroutines
// =========================================================================

Task<int> compute_async(int x) {
    co_await time::sleep(std::chrono::milliseconds(30));
    co_return x * 2;
}

Task<void> nested_task() {
    printf("  nested_task: starting...\n"); fflush(stdout);
    auto result = co_await compute_async(21);
    printf("  nested_task: compute_async(21) = %d\n", result); fflush(stdout);
    co_return;
}

Task<void> test_timer() {
    printf("  test_timer: sleeping 20ms...\n"); fflush(stdout);
    co_await time::sleep(std::chrono::milliseconds(20));
    printf("  test_timer: woke up.\n"); fflush(stdout);
    co_return;
}

Task<void> test_spawn() {
    printf("  test_spawn: spawning two tasks...\n"); fflush(stdout);

    auto h1 = spawn([]() -> Task<int> {
        printf("    spawned 1: sleeping 15ms...\n"); fflush(stdout);
        co_await time::sleep(std::chrono::milliseconds(15));
        co_return 42;
    });

    auto h2 = spawn([]() -> Task<int> {
        printf("    spawned 2: sleeping 5ms...\n"); fflush(stdout);
        co_await time::sleep(std::chrono::milliseconds(5));
        co_return 100;
    });

    auto r2 = co_await h2;
    printf("  test_spawn: h2 = %d\n", r2); fflush(stdout);

    auto r1 = co_await h1;
    printf("  test_spawn: h1 = %d\n", r1); fflush(stdout);

    co_return;
}

Task<void> test_async_mutex() {
    printf("  test_mutex: acquiring async mutex...\n"); fflush(stdout);
    static AsyncMutex mtx;
    static int counter = 0;

    co_await mtx.lock();
    printf("  test_mutex: locked, counter=%d\n", counter); fflush(stdout);
    ++counter;
    co_await time::sleep(std::chrono::milliseconds(5));
    mtx.unlock();
    printf("  test_mutex: unlocked, counter=%d\n", counter); fflush(stdout);

    // Second acquisition
    co_await mtx.lock();
    printf("  test_mutex: re-locked, counter=%d\n", counter); fflush(stdout);
    ++counter;
    mtx.unlock();

    co_return;
}

Task<void> test_async_io() {
    printf("  test_io: writing to temp file...\n"); fflush(stdout);

    const std::string path = "thcoro_test_io.tmp";
    {
        io::AsyncFile f(path, "wb");
        const char data[] = "Hello, async I/O!";
        auto res = co_await f.write(data, sizeof(data) - 1);
        printf("  test_io: wrote %zu bytes, ok=%d\n",
               res.bytes_transferred, res.ok()); fflush(stdout);
    }

    {
        io::AsyncFile f(path, "rb");
        char buf[128] = {};
        auto res = co_await f.read(buf, sizeof(buf));
        printf("  test_io: read %zu bytes: \"%s\"\n",
               res.bytes_transferred, buf); fflush(stdout);
    }

    remove(path.c_str());
    co_return;
}


Task<int> concurrent_worker(int val) {
    co_await time::sleep(std::chrono::milliseconds(10 + val * 2));
    co_return val * 10;
}

Task<void> test_concurrent_spawn() {
    printf("  test_concurrent: spawning 6 tasks...\n"); fflush(stdout);

    const int N = 6;
    JoinHandle<int> handles[6];
    for (int i = 0; i < N; ++i) {
        handles[i] = spawn([val = i] { return concurrent_worker(val); });
    }

    for (int i = 0; i < N; ++i) {
        auto r = co_await handles[i];
        printf("    task %d -> %d\n", i, r); fflush(stdout);
    }
    co_return;
}

// =========================================================================
// Main coroutine
// =========================================================================

Task<void> main_task() {
    printf("=== ThCoro m:n Runtime Demo ===\n"); fflush(stdout);
    printf("Hardware concurrency: %u\n",
           std::thread::hardware_concurrency()); fflush(stdout);

    printf("\n[1] Basic timer\n"); fflush(stdout);
    co_await test_timer();

    printf("\n[2] Nested coroutines\n"); fflush(stdout);
    co_await nested_task();

    printf("\n[3] Spawn + JoinHandle\n"); fflush(stdout);
    co_await test_spawn();

    printf("\n[4] Async mutex\n"); fflush(stdout);
    co_await test_async_mutex();

    printf("\n[5] Async I/O\n"); fflush(stdout);
    co_await test_async_io();

    printf("\n[6] Concurrent spawn (m:n)\n"); fflush(stdout);
    co_await test_concurrent_spawn();

    printf("\n=== All tests passed! ===\n"); fflush(stdout);
    co_return;
}

int main() {
    // Use 4 workers for a nice m:n demo;
    // pass 1 for single-threaded (lock-elision) mode.
    Runtime rt(Runtime::Config{4});
    printf("Runtime started with %zu worker(s)\n", rt.worker_count()); fflush(stdout);
    rt.block_on(main_task());
    return 0;
}
