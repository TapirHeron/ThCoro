add_library(thcoro task.cpp runtime.cpp io.cpp mutex.cpp time.cpp join_handle.cpp)
target_include_directories(thcoro PUBLIC ${CMAKE_CURRENT_SOURCE_DIR}/include)
