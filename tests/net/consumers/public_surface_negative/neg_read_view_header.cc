/**
 * expect-missing-header: bbt/infra/net/ReadView.hpp
 */
#include <bbt/infra/net/ReadView.hpp>

/**
 * TCP/TLS View 已全退役：不做非消费借用替代，读取只走复制消费的 TryRead/Read。
 */
void Probe() {}
