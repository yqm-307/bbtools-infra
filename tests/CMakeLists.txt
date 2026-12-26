# tests/ 顶层编排：各模块测试统一收归各自子目录；命名与 label 约定见 docs/conventions.md §6。
if(BBT_INFRA_MIXED_SOAK)
    add_subdirectory(mixed_soak)
endif()
if(BBT_INFRA_QUAL_SUITE)
    add_subdirectory(qual)
endif()

add_subdirectory(common)
add_subdirectory(diagnostic)
add_subdirectory(config)
add_subdirectory(mongo)
