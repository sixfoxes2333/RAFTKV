cmake_minimum_required(VERSION 3.16)
project(KV LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)

find_package(Threads REQUIRED)
enable_testing()

add_compile_options(-Wall -Wextra)
include_directories("${CMAKE_CURRENT_SOURCE_DIR}/src")

# 程序和压测工具

add_executable(kvserver
    src/main.cpp
    src/net/reactor.cpp
    src/net/connection.cpp
    src/base/buffer.cpp
    src/storage/storage.cpp
    src/storage/record.cpp
    src/net/protocol.cpp
    src/app/storage_worker.cpp
    src/raft/node/worker.cpp
    src/raft/transport/config.cpp
    src/raft/core/core.cpp
    src/raft/core/apply.cpp
    src/raft/core/state.cpp
    src/raft/core/logstore.cpp
    src/raft/transport/transport.cpp
    src/raft/protocol/rpc_codec.cpp
    src/raft/protocol/rpc_validate.cpp
    src/raft/protocol/command.cpp
    src/raft/node/state_machine.cpp
)
target_link_libraries(kvserver PRIVATE Threads::Threads)

add_executable(kvclient
    src/tools/client.cpp
    src/net/protocol.cpp
)

add_executable(kvbench
    tests/kvbench.cpp
    src/net/protocol.cpp
)
target_link_libraries(kvbench PRIVATE Threads::Threads)

# 手工测试辅助程序

add_executable(crash_writer
    tests/crash_writer.cpp
    src/storage/storage.cpp
    src/storage/record.cpp
)

add_executable(raft_worker_node
    tests/raft_worker_node.cpp
    src/raft/node/worker.cpp
    src/raft/transport/config.cpp
    src/raft/core/core.cpp
    src/raft/core/apply.cpp
    src/raft/core/state.cpp
    src/raft/core/logstore.cpp
    src/raft/transport/transport.cpp
    src/raft/protocol/rpc_codec.cpp
    src/raft/protocol/rpc_validate.cpp
    src/raft/protocol/command.cpp
    src/raft/node/state_machine.cpp
    src/app/storage_worker.cpp
    src/storage/storage.cpp
    src/net/protocol.cpp
    src/storage/record.cpp
)
target_link_libraries(raft_worker_node PRIVATE Threads::Threads)

# 测试

add_executable(test_storage
    tests/test_storage.cpp
    src/storage/storage.cpp
    src/storage/record.cpp
)

add_executable(test_noncopyable
    tests/test_noncopyable.cpp
)

add_executable(test_recovery
    tests/test_recovery.cpp
    src/storage/storage.cpp
    src/storage/record.cpp
)

add_executable(test_protocol
    tests/test_protocol.cpp
    src/net/protocol.cpp
)

add_executable(test_storage_worker
    tests/test_storage_worker.cpp
    src/app/storage_worker.cpp
    src/net/protocol.cpp
    src/storage/storage.cpp
    src/storage/record.cpp
)
target_link_libraries(test_storage_worker PRIVATE Threads::Threads)

add_executable(test_raft_state
    tests/test_raft_state.cpp
    src/raft/core/state.cpp
    src/storage/record.cpp
)

add_executable(test_logstore
    tests/test_logstore.cpp
    src/raft/core/logstore.cpp
)

add_executable(test_raft_core
    tests/test_raft_core.cpp
    src/raft/core/core.cpp
)

add_executable(test_raft_core_alloc
    tests/test_raft_core_alloc.cpp
    src/raft/core/core.cpp
)

add_executable(test_raft_election
    tests/test_raft_election.cpp
    src/raft/core/core.cpp
)

add_executable(test_raft_append
    tests/test_raft_append.cpp
    src/raft/core/core.cpp
)

add_executable(test_raft_append_persist
    tests/test_raft_append_persist.cpp
    src/raft/core/core.cpp
    src/raft/core/apply.cpp
    src/raft/core/state.cpp
    src/raft/core/logstore.cpp
    src/storage/record.cpp
)

add_executable(test_raft_append_response
    tests/test_raft_append_response.cpp
    src/raft/core/core.cpp
)

add_executable(test_raft_proposal
    tests/test_raft_proposal.cpp
    src/raft/core/core.cpp
    src/raft/core/apply.cpp
    src/raft/core/state.cpp
    src/raft/core/logstore.cpp
    src/storage/record.cpp
)

add_executable(test_raft_commit
    tests/test_raft_commit.cpp
    src/raft/core/core.cpp
)

add_executable(test_raft_follower_commit
    tests/test_raft_follower_commit.cpp
    src/raft/core/core.cpp
    src/raft/core/apply.cpp
    src/raft/core/state.cpp
    src/raft/core/logstore.cpp
    src/storage/record.cpp
)

add_executable(test_raft_rpc_codec
    tests/test_raft_rpc_codec.cpp
    src/raft/protocol/rpc_codec.cpp
)

add_executable(test_raft_rpc_codec_body
    tests/test_raft_rpc_codec_body.cpp
    src/raft/protocol/rpc_codec.cpp
)

add_executable(test_raft_rpc_validate
    tests/test_raft_rpc_validate.cpp
    src/raft/protocol/rpc_validate.cpp
    src/raft/core/core.cpp
    src/raft/core/apply.cpp
    src/raft/core/state.cpp
    src/raft/core/logstore.cpp
    src/storage/record.cpp
)

add_executable(test_raft_config
    tests/test_raft_config.cpp
    src/raft/transport/config.cpp
)

add_executable(test_raft_transport
    tests/test_raft_transport.cpp
    src/raft/transport/transport.cpp
    src/raft/transport/config.cpp
    src/raft/protocol/rpc_codec.cpp
    src/raft/protocol/rpc_validate.cpp
    src/raft/core/core.cpp
    src/storage/record.cpp
)
target_link_options(test_raft_transport PRIVATE "-Wl,--wrap=send" "-Wl,--wrap=connect")

add_executable(test_raft_worker_init
    tests/test_raft_worker_init.cpp
    src/raft/node/worker.cpp
    src/raft/core/apply.cpp
    src/raft/transport/config.cpp
    src/raft/core/core.cpp
    src/raft/core/state.cpp
    src/raft/core/logstore.cpp
    src/raft/transport/transport.cpp
    src/raft/protocol/rpc_codec.cpp
    src/raft/protocol/rpc_validate.cpp
    src/raft/protocol/command.cpp
    src/raft/node/state_machine.cpp
    src/app/storage_worker.cpp
    src/storage/storage.cpp
    src/net/protocol.cpp
    src/storage/record.cpp
)
target_link_libraries(test_raft_worker_init PRIVATE Threads::Threads)

add_executable(test_raft_core_scenarios
    tests/test_raft_core_scenarios.cpp
    src/raft/core/core.cpp
    src/raft/core/apply.cpp
    src/raft/core/state.cpp
    src/raft/core/logstore.cpp
    src/storage/record.cpp
)

add_executable(test_raft_worker_live
    tests/test_raft_worker_live.cpp
    src/raft/node/worker.cpp
    src/raft/transport/config.cpp
    src/raft/core/core.cpp
    src/raft/core/apply.cpp
    src/raft/core/state.cpp
    src/raft/core/logstore.cpp
    src/raft/transport/transport.cpp
    src/raft/protocol/rpc_codec.cpp
    src/raft/protocol/rpc_validate.cpp
    src/raft/protocol/command.cpp
    src/raft/node/state_machine.cpp
    src/app/storage_worker.cpp
    src/storage/storage.cpp
    src/net/protocol.cpp
    src/storage/record.cpp
)
target_link_libraries(test_raft_worker_live PRIVATE Threads::Threads)
target_link_options(test_raft_worker_live PRIVATE "-Wl,--wrap=epoll_wait")

add_executable(test_crc32_threads
    tests/test_crc32_threads.cpp
    src/storage/record.cpp
)
target_link_libraries(test_crc32_threads PRIVATE Threads::Threads)

add_executable(test_raft_command
    tests/test_raft_command.cpp
    src/raft/protocol/command.cpp
    src/net/protocol.cpp
)

add_executable(test_storage_rebuild
    tests/test_storage_rebuild.cpp
    src/storage/storage.cpp
    src/storage/record.cpp
    src/app/storage_worker.cpp
    src/net/protocol.cpp
)
target_link_libraries(test_storage_rebuild PRIVATE Threads::Threads)

add_executable(test_raft_state_machine
    tests/test_raft_state_machine.cpp
    src/raft/node/state_machine.cpp
    src/raft/protocol/command.cpp
    src/storage/storage.cpp
    src/storage/record.cpp
    src/app/storage_worker.cpp
    src/net/protocol.cpp
)
target_link_libraries(test_raft_state_machine PRIVATE Threads::Threads)

add_executable(cluster_test
    tests/cluster_test.cpp
)
target_link_libraries(cluster_test PRIVATE Threads::Threads)

# CTest
foreach(unit_test
    test_storage
    test_recovery
    test_protocol
    test_noncopyable
    test_storage_worker
    test_crc32_threads
    test_raft_state
    test_logstore
    test_raft_core
    test_raft_core_alloc
    test_raft_election
    test_raft_append
    test_raft_append_persist
    test_raft_append_response
    test_raft_proposal
    test_raft_commit
    test_raft_follower_commit
    test_raft_core_scenarios
    test_raft_rpc_codec
    test_raft_rpc_codec_body
    test_raft_rpc_validate
    test_raft_config
    test_raft_transport
    test_raft_command
    test_storage_rebuild
    test_raft_state_machine
    test_raft_worker_init
    test_raft_worker_live
)
    add_test(NAME ${unit_test} COMMAND ${unit_test})
    set_tests_properties(${unit_test} PROPERTIES TIMEOUT 180)
endforeach()

add_test(NAME cluster_test COMMAND cluster_test $<TARGET_FILE:kvserver>)
set_tests_properties(cluster_test PROPERTIES TIMEOUT 120)
