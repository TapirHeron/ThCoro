#include <cstdio>
#include <chrono>
#include "thcoro.h"

using namespace thcoro;

Task<int> compute_async(int x) {
    co_await time::sleep(std::chrono::milliseconds(50));
    co_return x * 2;
}

Task<void> nested_task() {
    printf("  nested_task: starting...\n"); fflush(stdout);
    auto result = co_await compute_async(21);
    printf("  nested_task: compute_async(21) = %d\n", result); fflush(stdout);
    co_return;
}

Task<void> test_timer_only() {
    printf("  test_timer: sleeping 30ms...\n"); fflush(stdout);
    co_await time::sleep(std::chrono::milliseconds(30));
    printf("  test_timer: woke up.\n"); fflush(stdout);
    co_return;
}

Task<void> main_task() {
    printf("=== ThCoro Runtime Demo ===\n"); fflush(stdout);

    printf("[1] Testing basic timer...\n"); fflush(stdout);
    co_await test_timer_only();

    printf("[2] Testing spawn...\n"); fflush(stdout);
    auto h1 = spawn([]() -> Task<int> {
        printf("    spawned task 1: sleeping 20ms...\n"); fflush(stdout);
        co_await time::sleep(std::chrono::milliseconds(20));
        printf("    spawned task 1: returning 42\n"); fflush(stdout);
        co_return 42;
    });

    auto h2 = spawn([]() -> Task<int> {
        printf("    spawned task 2: sleeping 10ms...\n"); fflush(stdout);
        co_await time::sleep(std::chrono::milliseconds(10));
        printf("    spawned task 2: returning 100\n"); fflush(stdout);
        co_return 100;
    });

    auto r2 = co_await h2;
    printf("  join_handle result from task2: %d\n", r2); fflush(stdout);

    auto r1 = co_await h1;
    printf("  join_handle result from task1: %d\n", r1); fflush(stdout);

    printf("[3] Testing nested coroutines...\n"); fflush(stdout);
    co_await nested_task();

    printf("=== All tests passed! ===\n"); fflush(stdout);
    co_return;
}

int main() {
    Runtime rt;
    rt.block_on(main_task());
    return 0;
}
