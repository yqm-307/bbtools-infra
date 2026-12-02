# OpenSSL is a direct opt-in dependency, independent of hiredis' private prefix.
set(BBT_OPENSSL_PREFIX "" CACHE PATH "Explicit OpenSSL 3 installation prefix for Redis TLS")
if(NOT IS_ABSOLUTE "${BBT_OPENSSL_PREFIX}" OR NOT IS_DIRECTORY "${BBT_OPENSSL_PREFIX}")
    message(FATAL_ERROR "Redis TLS requires an explicit absolute BBT_OPENSSL_PREFIX")
endif()
set(OPENSSL_ROOT_DIR "${BBT_OPENSSL_PREFIX}")
# Include the distro multiarch layout even when pkg-config is unavailable.
find_library(OPENSSL_SSL_LIBRARY NAMES ssl PATHS "${OPENSSL_ROOT_DIR}"
    PATH_SUFFIXES "lib/${CMAKE_LIBRARY_ARCHITECTURE}" lib lib64 NO_DEFAULT_PATH)
find_library(OPENSSL_CRYPTO_LIBRARY NAMES crypto PATHS "${OPENSSL_ROOT_DIR}"
    PATH_SUFFIXES "lib/${CMAKE_LIBRARY_ARCHITECTURE}" lib lib64 NO_DEFAULT_PATH)
find_path(OPENSSL_INCLUDE_DIR NAMES openssl/ssl.h PATHS "${OPENSSL_ROOT_DIR}"
    PATH_SUFFIXES include NO_DEFAULT_PATH)
if(NOT OPENSSL_INCLUDE_DIR OR NOT OPENSSL_SSL_LIBRARY OR NOT OPENSSL_CRYPTO_LIBRARY)
    message(FATAL_ERROR "Redis TLS could not find OpenSSL headers and libraries in BBT_OPENSSL_PREFIX")
endif()
find_package(OpenSSL 3 REQUIRED MODULE COMPONENTS SSL Crypto)
if(NOT OPENSSL_VERSION MATCHES "^3[.]")
    message(FATAL_ERROR "Redis TLS requires OpenSSL major version 3")
endif()
get_filename_component(_openssl_prefix "${BBT_OPENSSL_PREFIX}" REALPATH)
foreach(_openssl_path IN ITEMS "${OPENSSL_INCLUDE_DIR}" "${OPENSSL_SSL_LIBRARY}" "${OPENSSL_CRYPTO_LIBRARY}")
    get_filename_component(_openssl_resolved "${_openssl_path}" REALPATH)
    string(FIND "${_openssl_resolved}/" "${_openssl_prefix}/" _openssl_inside)
    if(NOT _openssl_inside EQUAL 0)
        message(FATAL_ERROR "Redis TLS OpenSSL headers and libraries must resolve inside BBT_OPENSSL_PREFIX")
    endif()
endforeach()