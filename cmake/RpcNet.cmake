# Locked protobuf provenance: docs/dependencies/protobuf-3.21.12.provenance.md.
set(BBT_PROTOBUF_PREFIX "" CACHE PATH "Explicit prefix containing the locked protobuf 3.21.12 inputs")
if(NOT IS_DIRECTORY "${BBT_PROTOBUF_PREFIX}")
    message(FATAL_ERROR "RPC requires a valid explicit BBT_PROTOBUF_PREFIX (locked protobuf 3.21.12)")
endif()
get_filename_component(BBT_PROTOBUF_PREFIX "${BBT_PROTOBUF_PREFIX}" REALPATH)

if(WIN32)
    include("${CMAKE_CURRENT_LIST_DIR}/ProtobufMsvc.cmake")
    bbt_add_msvc_protobuf()
    set(_protoc "$<TARGET_FILE:protobuf::protoc>")
    set(_protoc_deps protobuf::protoc)
else()
    include("${CMAKE_CURRENT_LIST_DIR}/ProtobufLinux.cmake")
    bbt_find_linux_protobuf(_protoc _protoc_deps)
endif()

set(_rpc_proto "${PROJECT_SOURCE_DIR}/proto/bbt/infra/rpc/v2/session_frame.proto")
set(_rpc_gen "${PROJECT_BINARY_DIR}/generated/rpc_net")
file(MAKE_DIRECTORY "${_rpc_gen}")
add_custom_command(
    OUTPUT "${_rpc_gen}/bbt/infra/rpc/v2/session_frame.pb.cc"
           "${_rpc_gen}/bbt/infra/rpc/v2/session_frame.pb.h"
    COMMAND "${CMAKE_COMMAND}" "-DPROTOC=${_protoc}" -P "${CMAKE_CURRENT_LIST_DIR}/CheckProtoc.cmake"
    COMMAND ${_protoc} --proto_path "${PROJECT_SOURCE_DIR}/proto" --cpp_out "${_rpc_gen}" "${_rpc_proto}"
    DEPENDS "${_rpc_proto}" ${_protoc_deps} "${CMAKE_CURRENT_LIST_DIR}/CheckProtoc.cmake"
    COMMENT "Generate RPC SessionFrame with locked protobuf 3.21.12"
    VERBATIM)
add_library(bbt_infra_rpc_proto STATIC "${_rpc_gen}/bbt/infra/rpc/v2/session_frame.pb.cc")
target_include_directories(bbt_infra_rpc_proto PUBLIC "${_rpc_gen}")
target_link_libraries(bbt_infra_rpc_proto PUBLIC protobuf::libprotobuf)
target_compile_features(bbt_infra_rpc_proto PUBLIC cxx_std_17)
set_target_properties(bbt_infra_rpc_proto PROPERTIES POSITION_INDEPENDENT_CODE ON
    CXX_VISIBILITY_PRESET hidden VISIBILITY_INLINES_HIDDEN ON)

add_subdirectory("${PROJECT_SOURCE_DIR}/bbt/infra/rpc" bbt_infra_rpc_net)
