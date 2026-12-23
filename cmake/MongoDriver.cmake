# Resolve every driver package from the current explicit installation before
# loading any config. NO_DEFAULT_PATH alone does not bypass a cached <pkg>_DIR.
function(bbt_mongo_require_inside path prefix)
    file(RELATIVE_PATH relative "${prefix}" "${path}")
    if(IS_ABSOLUTE "${relative}" OR relative MATCHES "^[.][.](/|$)")
        message(FATAL_ERROR "Mongo driver path '${path}' is outside the explicit prefix '${prefix}'")
    endif()
endfunction()

function(bbt_mongo_package_dir package prefix_var)
    set(pattern "lib/cmake/${package}-*")
    file(GLOB dirs "${${prefix_var}}/${pattern}")
    list(LENGTH dirs count)
    set(diagnostic "${prefix_var}='${${prefix_var}}' 无效：")
    if(count EQUAL 0)
        message(FATAL_ERROR "${diagnostic}未找到 ${pattern}")
    elseif(NOT count EQUAL 1)
        message(FATAL_ERROR "${diagnostic}命中多个版本目录。\n"
            "${pattern} 命中 ${count} 个目录\n命中目录：${dirs}")
    elseif(NOT IS_DIRECTORY "${dirs}")
        message(FATAL_ERROR "${diagnostic}${pattern} 命中路径不是目录")
    endif()
    get_filename_component(prefix "${${prefix_var}}" REALPATH)
    get_filename_component(dir "${dirs}" REALPATH)
    bbt_mongo_require_inside("${dir}" "${prefix}")
    set(${package}_DIR "${dir}" PARENT_SCOPE)
    set(_bbt_${package}_prefix "${prefix}" PARENT_SCOPE)
endfunction()

bbt_mongo_package_dir(mongoc BBT_MONGOC_PREFIX)
bbt_mongo_package_dir(bson BBT_MONGOC_PREFIX)
bbt_mongo_package_dir(bsoncxx BBT_MONGOCXX_PREFIX)
bbt_mongo_package_dir(mongocxx BBT_MONGOCXX_PREFIX)

# Keep imported targets at the top level for both bbt/infra and tests. Pin the
# nested find_dependency calls too; a version directory without its config is
# incomplete, not a reason to search external package locations.
foreach(package IN ITEMS mongoc bson bsoncxx mongocxx)
    set(dir "${${package}_DIR}")
    set(config "${dir}/${package}Config.cmake")
    set(dashed_config "${dir}/${package}-config.cmake")
    if((NOT EXISTS "${config}" OR IS_DIRECTORY "${config}") AND
       (NOT EXISTS "${dashed_config}" OR IS_DIRECTORY "${dashed_config}"))
        message(FATAL_ERROR "Mongo driver package '${package}' missing ${config} or ${dashed_config}")
    endif()
    foreach(candidate IN ITEMS "${config}" "${dashed_config}")
        if(EXISTS "${candidate}")
            get_filename_component(real_config "${candidate}" REALPATH)
            bbt_mongo_require_inside("${real_config}" "${_bbt_${package}_prefix}")
        endif()
    endforeach()
    set(_bbt_${package}_expected_dir "${dir}")
endforeach()

find_package(mongocxx CONFIG REQUIRED PATHS "${mongocxx_DIR}" NO_DEFAULT_PATH)

foreach(package IN ITEMS mongoc bson bsoncxx mongocxx)
    get_filename_component(dir "${${package}_CONFIG}" DIRECTORY)
    if(NOT dir STREQUAL _bbt_${package}_expected_dir)
        message(FATAL_ERROR "Mongo driver package '${package}' resolved outside '${_bbt_${package}_expected_dir}': '${dir}'")
    endif()
endforeach()