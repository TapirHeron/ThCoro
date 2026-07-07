add_library(thcoro task.cpp runtime.cpp)
target_include_directories(thcoro PUBLIC ${CMAKE_CURRENT_SOURCE_DIR}/include)
