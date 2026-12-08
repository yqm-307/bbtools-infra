/**
 * expect-error: use of deleted function
 */
#include <bbt/infra/net/Connection.hpp>

void Probe(bbt::infra::net::Connection& original)
{

    /**
     * Connection 是不可复制实体：值复制已删除，共享只经 std::shared_ptr。
     */
    bbt::infra::net::Connection copy(original);
    (void)copy;
}
