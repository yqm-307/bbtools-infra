execute_process(COMMAND ${PROTOC} --version
    OUTPUT_VARIABLE _version OUTPUT_STRIP_TRAILING_WHITESPACE RESULT_VARIABLE _rc)
if(NOT _rc STREQUAL "0" OR NOT _version STREQUAL "libprotoc 3.21.12")
    message(FATAL_ERROR "protoc must report libprotoc 3.21.12; got '${_version}' (exit ${_rc})")
endif()
