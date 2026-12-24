# Mongo 模块（仅在 BBT_INFRA_MONGO=ON 且 BBT_MONGOCXX_PREFIX 显式可用时产生目标；
# 未给前缀时仍对公共头执行独立自给编译检查）。
if(BBT_INFRA_MONGO AND BBT_MONGOCXX_PREFIX)
    find_package(Boost REQUIRED)
    find_package(Threads REQUIRED)

    add_library(bbt_infra_mongo STATIC
        Bson.cc
        Concern.cc
        Cursor.cc
        Database.cc
        Session.cc
        ChangeStream.cc
        Client.cc
        Types.cc
        detail/CollectionCommands.cc
        detail/BulkWrite.cc
        detail/SessionCommands.cc
        detail/Detail.cc
        detail/Op.cc
        detail/Process.cc
        detail/Runtime.cc
        detail/CollectionHandle.cc
        detail/Support.cc)
    add_library(bbt::infra_mongo ALIAS bbt_infra_mongo)

    target_include_directories(bbt_infra_mongo PRIVATE ${PROJECT_SOURCE_DIR})
    target_link_libraries(bbt_infra_mongo
        PUBLIC  bbt::infra_common bbt::infra_internal_debug
        PRIVATE Boost::boost Threads::Threads mongo::mongocxx_shared)
    if(NOT MSVC)
        target_compile_options(bbt_infra_mongo PRIVATE -Wall -Wextra)
    endif()
    bbt_share_module(bbt_infra_mongo FULL)
else()
    message(STATUS
        "BBT_MONGOCXX_PREFIX 未设置：跳过 bbt_infra_mongo 模块。"
        "接入 Mongo 客户端请传 -DBBT_MONGOCXX_PREFIX=<mongo-cxx-driver 安装前缀>"
        " 与 -DBBT_MONGOC_PREFIX=<mongo-c-driver 安装前缀>")
endif()

if(NOT _bbt_shared OR BBT_INFRA_MONGO)
bbt_add_header_selfcheck(
    TARGET bbt_infra_mongo_header_selfcheck
    LINK_TARGET bbt::infra_common
    PREFIX "bbt/infra/mongo"
    HEADERS mongo.hpp Bson.hpp Client.hpp Database.hpp Collection.hpp
            Index.hpp Aggregate.hpp Cursor.hpp Concern.hpp Session.hpp
            ChangeStream.hpp Types.hpp)
endif()
