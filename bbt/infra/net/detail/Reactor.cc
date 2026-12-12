#include <bbt/infra/net/detail/Reactor.hpp>
#include <bbt/infra/net/detail/ConnectionSocket.hpp>
#include <bbt/infra/net/Engine.hpp>

#include <algorithm>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <condition_variable>
#include <cstring>
#include <deque>
#include <exception>
#include <functional>
#include <stdexcept>
#include <future>
#include <memory>
#include <mutex>
#include <thread>
#include <unordered_map>
#include <utility>
#include <vector>

#include <netinet/tcp.h>
#include <sys/socket.h>
#include <sys/syscall.h>
#include <sys/uio.h>
#include <unistd.h>

#include <boost/asio/post.hpp>
#include <boost/asio/posix/stream_descriptor.hpp>
#include <boost/asio/steady_timer.hpp>

#include <bbt/coroutine/coroutine.hpp>
#include <bbt/coroutine/sync/CoWaiter.hpp>

#include <bbt/infra/detail/CloseWait.hpp>
#include <bbt/infra/net/LoadBalancing.hpp>
#include <bbt/infra/net/NativeSocket.hpp>
#include <bbt/infra/net/detail/CoInternal.hpp>
#include <bbt/infra/net/detail/DriverBinder.hpp>
#include <bbt/infra/net/detail/OptionsNormalize.hpp>
#include <bbt/infra/net/detail/ReactorDriver.hpp>
#include <bbt/infra/net/detail/ReceiveRing.hpp>
#include <bbt/infra/net/detail/WaitSet.hpp>

namespace bbt::infra::net {

void Reactor::ArmHookForTest(HookPoint point, std::function<void()> hook, bool once)
{
    if (m_impl->Hooks())
        m_impl->Hooks()->ArmOwner(point, m_index, std::move(hook), once);
}

void Reactor::InvokeHook(HookPoint point)
{
    if (m_impl->Hooks())
        m_impl->Hooks()->InvokeOwner(point, m_index);
}

void Reactor::KickPumpOwner()
{
    auto self = shared_from_this();
    (void)TryPostInternal([self] { self->PumpAllConnsOwner(); });
}

std::error_code FromBoost(const boost::system::error_code& error)
{
    if (!error) {
        return {};
    }
    return std::error_code(error.value(), std::system_category());
}

namespace {

constexpr std::size_t kPumpBudget = 32;

int GetSocketError(int fd)
{
    int value = 0;
    socklen_t length = sizeof(value);
    if (::getsockopt(fd, SOL_SOCKET, SO_ERROR, &value, &length) != 0) {
        return errno;
    }
    return value;
}

std::error_code ApplyStreamOptions(int fd, const NormalizedOptions& options)
{
    std::error_code first;
    auto note = [&first](std::error_code error) {
        if (error && !first) {
            first = error;
        }
    };
    if (options.tcp_no_delay) {
        int one = 1;
        if (::setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one)) != 0) {
            note(std::error_code(errno, std::system_category()));
        }
    }
    if (options.socket_recv_buffer != 0) {
        int value =
            static_cast<int>(std::min<std::size_t>(options.socket_recv_buffer, static_cast<std::size_t>(INT_MAX)));
        if (::setsockopt(fd, SOL_SOCKET, SO_RCVBUF, &value, sizeof(value)) != 0) {
            note(std::error_code(errno, std::system_category()));
        }
    }
    if (options.socket_send_buffer != 0) {
        int value =
            static_cast<int>(std::min<std::size_t>(options.socket_send_buffer, static_cast<std::size_t>(INT_MAX)));
        if (::setsockopt(fd, SOL_SOCKET, SO_SNDBUF, &value, sizeof(value)) != 0) {
            note(std::error_code(errno, std::system_category()));
        }
    }
    if (options.tcp_keep_alive.count() > 0) {
        int one = 1;
        if (::setsockopt(fd, SOL_SOCKET, SO_KEEPALIVE, &one, sizeof(one)) != 0) {
            note(std::error_code(errno, std::system_category()));
        }
        int idle = static_cast<int>(std::min<std::int64_t>(options.tcp_keep_alive.count(), INT_MAX));
        if (::setsockopt(fd, IPPROTO_TCP, TCP_KEEPIDLE, &idle, sizeof(idle)) != 0) {
            note(std::error_code(errno, std::system_category()));
        }
        int interval = static_cast<int>(
            std::min<std::int64_t>(std::max<std::int64_t>(1, options.tcp_keep_interval.count()), INT_MAX));
        if (::setsockopt(fd, IPPROTO_TCP, TCP_KEEPINTVL, &interval, sizeof(interval)) != 0) {
            note(std::error_code(errno, std::system_category()));
        }
        int count = static_cast<int>(std::min<std::size_t>(options.tcp_keep_count, static_cast<std::size_t>(INT_MAX)));
        if (count > 0 && ::setsockopt(fd, IPPROTO_TCP, TCP_KEEPCNT, &count, sizeof(count)) != 0) {
            note(std::error_code(errno, std::system_category()));
        }
    }
    return first;
}

std::error_code ApplyListenerOptions(NativeSocket& socket, const NormalizedOptions& options)
{
    std::error_code first;
    auto note = [&first](std::error_code error) {
        if (error && !first) {
            first = error;
        }
    };
    if (options.reuse_addr) {
        note(socket.SetReuseAddr(true));
    }
    if (options.reuse_port) {
        note(socket.SetReusePort(true));
    }
    if (options.socket_recv_buffer != 0) {
        note(socket.SetReadBuffer(
            static_cast<int>(std::min<std::size_t>(options.socket_recv_buffer, static_cast<std::size_t>(INT_MAX)))));
    }
    if (options.socket_send_buffer != 0) {
        note(socket.SetWriteBuffer(
            static_cast<int>(std::min<std::size_t>(options.socket_send_buffer, static_cast<std::size_t>(INT_MAX)))));
    }
    return first;
}

// clang-format off
}
// clang-format on

/**
 * ---- Reactor definitions ----
 */
Reactor::Reactor(EngineImpl* impl, std::size_t index, std::shared_ptr<ReactorDriver> driver) :
    m_impl(impl),
    m_index(index),
    m_driver(std::move(driver)),
    m_contextLease(m_driver),
    m_serviceSeal(impl->SealToken()),
    m_wakeHooks(impl->Hooks())
{
}

Reactor::~Reactor() = default;

bool Reactor::ImplSealed() const
{
    return m_impl->IsSealed();
}

std::size_t Reactor::ConnCount()
{
    std::lock_guard<std::mutex> lock(m_membersMutex);
    return m_conns.size();
}

std::size_t Reactor::ReadLowWater() const
{
    return std::max<std::size_t>(1, m_impl->Options().max_inbound_bytes / 2);
}

std::error_code Reactor::InstallOnOwner(const std::vector<Address>& addresses)
{
    const auto install_delay = m_impl->DelayCount(DelayPoint::Install);
    if (install_delay > 0) {
        timespec ts{};
        ts.tv_sec = install_delay / 1000;
        ts.tv_nsec = (install_delay % 1000) * 1000000L;
        (void)::syscall(SYS_nanosleep, &ts, nullptr);
    }
    if (!addresses.empty() && m_impl->AcceptStopRequested()) {
        return std::make_error_code(std::errc::operation_canceled);
    }
    if (m_installed.load()) {
        return {};
    }
    m_driver->SetTickHook([weak = weak_from_this()] {
        if (auto self = weak.lock()) {
            self->PumpOwner();
        }
    });
    std::error_code first;
    for (const auto& address : addresses) {
        std::error_code error;
        NativeSocket socket = NativeSocket::Open(address.Family(), SocketType::Stream, error);
        if (!error) {
            error = ApplyListenerOptions(socket, m_impl->Options());
        }
        if (!error) {
            error = socket.Bind(address);
        }
        if (!error) {
            error = socket.Listen(256);
        }
        if (error) {
            first = error;
            break;
        }
        auto listener = std::make_shared<Listener>(Ctx());
        listener->local = socket.LocalAddress(error);
        if (error) {
            first = error;
            break;
        }
        const int fd = socket.Release();
        boost::system::error_code boost_error;
        listener->desc.assign(fd, boost_error);
        if (boost_error) {
            ::close(fd);
            first = FromBoost(boost_error);
            break;
        }
        listener->desc.non_blocking(true, boost_error);
        if (boost_error) {
            first = FromBoost(boost_error);
            break;
        }
        m_listeners.push_back(std::move(listener));
    }
    if (first) {
        boost::system::error_code ignored;
        for (auto& listener : m_listeners) {
            listener->desc.close(ignored);
        }
        m_listeners.clear();
        return first;
    }
    m_installed.store(true);
    if (!addresses.empty() && m_impl->AcceptStopRequested()) {

        /**
         * Run 前/安装中已封口：本次安装不得留存监听，把已打开的 fd 关闭、
         * 返回错误，由 Run 走安装失败收口、不发布 Running。
         */
        boost::system::error_code ignored;
        for (auto& listener : m_listeners) {
            listener->desc.close(ignored);
        }
        m_listeners.clear();
        return std::make_error_code(std::errc::operation_canceled);
    }
    ArmAcceptAll();
    return {};
}

std::vector<Address> Reactor::LocalAddresses() const
{
    std::vector<Address> out;
    out.reserve(m_listeners.size());
    for (const auto& listener : m_listeners) {
        out.push_back(listener->local);
    }
    return out;
}

void Reactor::ArmAcceptAll()
{
    if (!m_installed.load() || m_sealed.load() || m_impl->IsSealed() || m_impl->AcceptStopRequested()) {

        /**
         * 接收域已独立封口：不再重挂监听
         */
        return;
    }
    for (auto& listener : m_listeners) {
        ArmAccept(listener);
    }
}

void Reactor::ArmAccept(const std::shared_ptr<Listener>& listener)
{
    if (!m_installed.load() || m_sealed.load() || m_impl->IsSealed() || m_impl->AcceptStopRequested()) {

        /**
         * 封口后不再 arm，释放的预留由 Reservation 析构回收
         */
        return;
    }
    bool expected = false;
    if (!listener->armed.compare_exchange_strong(expected, true)) {
        return;
    }

    /**
     * 先预留有界 handoff 容量，再做 native accept；满则暂停（不 arm）。
     */
    auto reservation = m_impl->TryReserveHandoff();
    if (!reservation) {
        listener->armed.store(false);
        return;
    }
    auto self = shared_from_this();
    listener->desc.async_wait(
        TcpWait::wait_read, [self, listener, reservation](const boost::system::error_code& error) mutable {
            listener->armed.store(false);
            if (error) {
                if (error != asio::error::operation_aborted) {
                    self->RecordAcceptError(FromBoost(error));
                }
                return;
            }
            self->DoAccept(listener, std::move(reservation));
        });
}

void Reactor::DoAccept(const std::shared_ptr<Listener>& listener, std::shared_ptr<HandoffReservation> reservation)
{
    if (m_sealed.load() || !m_installed.load() || m_impl->IsSealed()) {
        return;
    }
    sockaddr_storage storage{};
    socklen_t length = sizeof(storage);

    /**
     * 每次只接纳一个：等 sub 完成登记后再重挂 main（LB 看到真实活跃数）。
     */
    const int fd = static_cast<int>(::syscall(
        SYS_accept4,
        listener->desc.native_handle(),
        reinterpret_cast<sockaddr*>(&storage),
        &length,
        SOCK_NONBLOCK | SOCK_CLOEXEC));
    if (fd < 0) {
        if (errno == EAGAIN || errno == EWOULDBLOCK) {

            /**
             * 虚假就绪：释放预留后重挂（封口后 ArmAccept 不再重挂）
             */
            ArmAccept(listener);
            return;
        }
        if (errno == EINTR) {
            ArmAccept(listener);
            return;
        }
        RecordAcceptError(std::error_code(errno, std::system_category()));
        return;
    }
    FdHandle handle(fd);
    if (m_impl->AcceptStopRequested()) {

        /**
         * fd 由 handle 析构物理关闭，预留随 reservation 析构释放，不重挂监听。
         */
        return;
    }
    Address peer = Address::FromNative(reinterpret_cast<sockaddr*>(&storage), length);
    std::shared_ptr<Reactor> target = m_impl->PickSub(peer);
    if (!target) {

        /**
         * 无 sub owner：不接纳，fd 由 FdHandle 关闭，预留释放。
         */
        return;
    }
    if (!target->TryPost([target, handle = std::move(handle), reservation]() mutable {
            target->AdoptFdOnOwner(std::move(handle), {}, reservation);
        })) {
        m_impl->RecordError(std::make_error_code(std::errc::not_enough_memory));

        /**
         * post 失败：本次未移交，立即恢复接纳
         */
        ResumeMainAccept();
    }

    /**
 * 成功路径由 sub 在 ConnCount 更新后 ResumeMainAccept() 重挂（串行化）。
 */
}

void Reactor::RecordAcceptError(std::error_code error)
{
    m_impl->RecordError(error);
}

void Reactor::AdoptFdOnOwner(
    FdHandle fd,
    const std::shared_ptr<ConnectOp>& op,
    const std::shared_ptr<HandoffReservation>& reservation)
{
    if (m_sealed.load() || m_impl->IsSealed() || fd.Get() < 0 || (op && op->m_cancel_requested.load())) {
        if (op) {
            (void)fd.Close();
            FailConnectOnOwner(op, std::make_error_code(std::errc::operation_canceled));
        } else {
            ResumeMainAccept();
        }
        return;
    }
    std::shared_ptr<Connection> connection;
    std::error_code adopt_error;
    try {
        if (op && m_impl->TakeFault(FaultPoint::ConnectOwnerAllocation))
            throw std::bad_alloc();
        adopt_error = RegisterConnectionOnOwner(fd, connection);
    } catch (const std::bad_alloc&) {
        if (!op)
            throw;
        (void)fd.Close();
        FailConnectOnOwner(op, std::make_error_code(std::errc::not_enough_memory));
        return;
    }
    if (adopt_error) {
        (void)fd.Close();
        m_impl->RecordError(adopt_error);
        if (op) {
            FailConnectOnOwner(op, adopt_error);
        } else {
            ResumeMainAccept();
        }
        return;
    }
    m_impl->AddConnection();

    if (op) {

        /**
         * 即使协程放弃领取，预留也跟随已接管 socket 的实体直到真实关闭。
         */
        connection->AdoptDialReservation(std::move(op->m_dialReservation));
        op->AuthorizeDelivery();
        InvokePreAuthBarrier();
        if (m_impl->IsSealed()) {
            const auto canceled = std::make_error_code(std::errc::operation_canceled);
            connection->CancelControl();
            RemoveConn(connection);
            FailConnectOnOwner(op, canceled);
            return;
        }
        InvokePostAuthBarrier();
        auto handler = m_impl->Handler();
        if (!op->Complete(connection, {}, handler != nullptr)) {
            connection->ShutdownOwner(std::make_error_code(std::errc::operation_canceled));
            if (connection->Released()) {
                RemoveConn(connection);
            }
            FinishConnectCallback(op);
            return;
        }
        if (handler) {

            /**
             * 回调可提交下一次拨号，须先归还额度。关停仍等本次回调退出。
             */
            RemoveConnect(op->Id());
            SafeHandler([&] { handler->OnConnect(connection, {}, op->Id()); });
        }
        FinishConnectCallback(op);
    } else {

        /**
         * OnAccept 的同一开始授权点：入口早查不是授权，最后一次紧邻派发的
         * 原子检查才与封口线性化。
         */
        InvokePreAuthBarrier();
        const bool authorized = m_impl->AuthorizeAccept();
        if (!authorized) {
            connection->CancelControl();
            RemoveConn(connection);
            return;
        }
        InvokePostAuthBarrier();
        if (m_impl->AcceptEnabled() && reservation) {
            if (!m_impl->CommitHandoff(connection, reservation)) {
                connection->ShutdownOwner(std::make_error_code(std::errc::operation_canceled));
                if (connection->Released()) {
                    RemoveConn(connection);
                }
                return;
            }
        } else if (reservation) {
            reservation->Commit();
        }

        /**
         * handoff 与 raw 不互吞：raw 有 handler 仍交付 OnAccept。
         */
        if (m_impl->Handler()) {
            SafeHandler([this, connection] { m_impl->Handler()->OnAccept(connection); });
        }
    }
    connection->PumpOwner();
    if (!op) {
        ResumeMainAccept();
    }
}

std::error_code Reactor::RegisterConnectionOnOwner(FdHandle& fd, std::shared_ptr<Connection>& out)
{
    TcpWait descriptor(Ctx());
    boost::system::error_code error;
    descriptor.assign(fd.Get(), error);
    if (error)
        return FromBoost(error);
    (void)fd.Release();
    descriptor.non_blocking(true, error);
    if (error)
        return FromBoost(error);
    if (const auto option_error = ApplyStreamOptions(descriptor.native_handle(), m_impl->Options()))
        m_impl->RecordError(option_error);

    const auto id = m_impl->NextConnectionId();
    auto connection = std::shared_ptr<Connection>(new Connection(
        id,
        m_impl->Options().max_inbound_bytes,
        m_impl->Options().max_outbound_bytes,
        m_impl->Options().max_pending_events,
        m_impl->SealToken(),
        m_impl->Hooks(),
        weak_from_this(),
        std::make_unique<ConnectionSocket>(std::move(descriptor)),
        m_impl->Handler()));
    std::lock_guard<std::mutex> lock(m_membersMutex);
    m_conns.emplace(id, DispatchEntry{connection});
    out = std::move(connection);
    return {};
}

void Reactor::BeginConnectOnOwner(const Address& address, const std::shared_ptr<ConnectOp>& op)
{
    ++m_pending_connect_callbacks;
    if (m_impl->IsSealed() || op->m_cancel_requested.load()) {
        FailConnectOnOwner(op, std::make_error_code(std::errc::operation_canceled));
        return;
    }
    const auto delay = m_impl->DelayCount(DelayPoint::ConnectStart);
    if (delay <= 0) {
        StartConnectSocketOnOwner(address, op);
        return;
    }
    try {
        op->m_timer = std::make_unique<asio::steady_timer>(Ctx(), std::chrono::milliseconds(delay));
        op->m_timer->async_wait([self = shared_from_this(), address, op](const boost::system::error_code& error) {
            op->m_timer.reset();
            if (error == asio::error::operation_aborted) {
                self->FailConnectOnOwner(op, std::make_error_code(std::errc::operation_canceled));
            } else if (error) {
                self->FailConnectOnOwner(op, FromBoost(error));
            } else {
                self->StartConnectSocketOnOwner(address, op);
            }
        });
    } catch (const std::bad_alloc&) {
        op->m_timer.reset();
        FailConnectOnOwner(op, std::make_error_code(std::errc::not_enough_memory));
    }
}

void Reactor::StartConnectSocketOnOwner(const Address& address, const std::shared_ptr<ConnectOp>& op)
{
    InvokeConnectStartBarrier();
    if (m_impl->IsSealed() || op->m_cancel_requested.load()) {
        FailConnectOnOwner(op, std::make_error_code(std::errc::operation_canceled));
        return;
    }
    std::error_code error;
    NativeSocket socket = NativeSocket::Open(address.Family(), SocketType::Stream, error);
    if (!error) {
        error = ApplyStreamOptions(socket.Fd(), m_impl->Options());
    }
    if (!error) {
        error = socket.Connect(address);
        if (error.value() == EINPROGRESS || error.value() == EWOULDBLOCK) {
            error.clear();
        }
    }
    if (error) {
        (void)socket.Close();
        FailConnectOnOwner(op, error);
        return;
    }

    try {
        auto descriptor = std::make_unique<TcpWait>(Ctx());
        boost::system::error_code boost_error;
        descriptor->assign(socket.Fd(), boost_error);
        if (!boost_error) {
            (void)socket.Release();
            descriptor->non_blocking(true, boost_error);
        }
        error = FromBoost(boost_error);
        if (!error) {
            op->m_descriptor = std::move(descriptor);
            op->m_descriptor->async_wait(
                TcpWait::wait_write, [self = shared_from_this(), op](const boost::system::error_code& wait_error) {
                    auto descriptor = std::move(op->m_descriptor);
                    std::error_code error = FromBoost(wait_error);
                    if (self->m_impl->IsSealed() || op->m_cancel_requested.load()) {
                        error = std::make_error_code(std::errc::operation_canceled);
                    } else if (!error) {
                        const int socket_error = GetSocketError(descriptor->native_handle());
                        if (socket_error) {
                            error = {socket_error, std::system_category()};
                        }
                    }
                    if (error) {
                        boost::system::error_code ignored;
                        descriptor->close(ignored);
                        self->FailConnectOnOwner(op, error);
                        return;
                    }
                    self->DeliverConnectOnOwner(FdHandle(descriptor->release()), op);
                });
            return;
        }
    } catch (const std::bad_alloc&) {
        error = std::make_error_code(std::errc::not_enough_memory);
    }
    (void)socket.Close();
    op->m_descriptor.reset();
    FailConnectOnOwner(op, error);
}

void Reactor::DeliverConnectOnOwner(FdHandle fd, const std::shared_ptr<ConnectOp>& op)
{
    const auto delay = m_impl->DelayCount(DelayPoint::ConnectDelivery);
    if (delay <= 0) {
        AdoptFdOnOwner(std::move(fd), op);
        return;
    }

    /**
     * 测试在 TCP 已建立后的交付窗口观察超时与物理回收的先后。
     */
    op->m_delivery_fd = std::move(fd);
    try {
        op->m_timer = std::make_unique<asio::steady_timer>(Ctx(), std::chrono::milliseconds(delay));
        op->m_timer->async_wait([self = shared_from_this(), op](const boost::system::error_code& error) {
            op->m_timer.reset();
            if (error) {
                (void)op->m_delivery_fd.Close();
                const auto cause = error == asio::error::operation_aborted
                                       ? std::make_error_code(std::errc::operation_canceled)
                                       : FromBoost(error);
                self->FailConnectOnOwner(op, cause);
                return;
            }
            self->AdoptFdOnOwner(std::move(op->m_delivery_fd), op);
        });
    } catch (const std::bad_alloc&) {
        op->m_timer.reset();
        (void)op->m_delivery_fd.Close();
        FailConnectOnOwner(op, std::make_error_code(std::errc::not_enough_memory));
    }
}

void Reactor::FailConnectOnOwner(const std::shared_ptr<ConnectOp>& op, std::error_code error)
{
    op->m_dialReservation.Reset();
    auto handler = m_impl->Handler();
    if (handler) {

        /**
         * 失败回调也可立即重拨。先归还额度，关停仍等本次回调退出。
         */
        RemoveConnect(op->Id());
        SafeHandler([&] { handler->OnConnect(nullptr, error, op->Id()); });
    }
    (void)op->Complete({}, error, handler != nullptr);
    FinishConnectCallback(op);
}

void Reactor::MarkDirty(const Connection& connection)
{
    // 业务线程持有的 Reactor 可能比 EngineImpl 活得更久。
    if (m_contextLease.expired() || m_sealed.load() || m_serviceSeal->load(std::memory_order_acquire)) {
        return;
    }
    if (m_wakeHooks) {
        m_wakeHooks->InvokeOwner(HookPoint::AfterDirtyWeakLock, m_index);
    }
    const auto id = connection.Id();
    {
        std::lock_guard<std::mutex> lock(m_membersMutex);
        const auto it = m_conns.find(id);

        /**
         * ID 用于定位；在成员锁内核对仍存活的 state，拒绝旧句柄命中复用的 ID。
         */
        if (m_sealed.load() || it == m_conns.end() || it->second.core.get() != &connection || it->second.queued) {
            return;
        }
        if (m_dirtyTail != 0) {
            m_conns.at(m_dirtyTail).next = id;
        } else {
            m_dirtyHead = id;
        }
        m_dirtyTail = id;
        it->second.queued = true;
    }
    {
        std::lock_guard<std::mutex> lock(m_driver_mutex);
        if (m_driver) {
            m_driver->Wake();
        }
    }
}

void Reactor::PumpOwner()
{
    if (!m_installed.load()) {
        return;
    }
    if (m_connect_cancel_pending.exchange(false)) {
        std::lock_guard<std::mutex> lock(m_connect_mutex);
        for (const auto& entry : m_connects) {
            if (entry.second->m_cancel_requested.load()) {
                CancelConnectOnOwner(*entry.second);
            }
        }
    }
    const auto begin = std::chrono::steady_clock::now();
    std::size_t pumped = 0;
    while (pumped < kPumpBudget) {
        std::shared_ptr<Connection> core;
        {
            std::lock_guard<std::mutex> lock(m_membersMutex);
            if (m_dirtyHead == 0) {
                break;
            }
            auto& entry = m_conns.at(m_dirtyHead);
            core = entry.core;
            m_dirtyHead = std::exchange(entry.next, 0);
            if (m_dirtyHead == 0) {
                m_dirtyTail = 0;
            }
            entry.queued = false;
        }
        core->PumpOwner();
        if (core->Released()) {
            RemoveConn(core);
        }
        ++pumped;

        /**
         * 跨连接批次时间预算：剩余留在 dirty 链表，下一轮继续（不丢不睡死）。
         */
        if (std::chrono::steady_clock::now() - begin >= std::chrono::milliseconds(1)) {
            break;
        }
    }
}

void Reactor::PumpAllConnsOwner()
{
    std::vector<std::shared_ptr<Connection>> conns;
    {
        std::lock_guard<std::mutex> lock(m_membersMutex);
        for (auto& entry : m_conns) {
            conns.push_back(entry.second.core);
        }
    }
    for (auto& core : conns) {
        core->PumpOwner();
        if (core->Released()) {
            RemoveConn(core);
        }
    }
}

void Reactor::RemoveConn(const std::shared_ptr<Connection>& core)
{
    if (!core) {
        return;
    }
    const std::uint64_t id = core->Id();
    {
        std::lock_guard<std::mutex> lock(m_membersMutex);
        const auto it = m_conns.find(id);
        if (it == m_conns.end() || it->second.core != core) {
            return;
        }
        if (it->second.queued) {
            auto* link = &m_dirtyHead;
            std::uint64_t prev = 0;
            while (*link != id) {
                prev = *link;
                link = &m_conns.at(prev).next;
            }
            *link = std::exchange(it->second.next, 0);
            if (m_dirtyTail == id) {
                m_dirtyTail = prev;
            }
            it->second.queued = false;
        }
        // 测试屏障保留在撤链与擦表之间，阻止晚 Wake 重新入链。
        InvokeRemoveBarrier();
        m_conns.erase(it);
    }
    m_impl->RemoveConnection();
}

void Reactor::FinishConnectCallback(const std::shared_ptr<ConnectOp>& op)
{
    {
        std::lock_guard<std::mutex> lock(op->m_mutex);
        op->m_owner_finished = true;
    }
    RetireConnect(*op);
    --m_pending_connect_callbacks;
    if (m_pending_connect_callbacks == 0 && m_on_pending_zero) {
        auto done = std::move(m_on_pending_zero);
        m_on_pending_zero = nullptr;

        /**
         * 最后一个 pending connect 终态已在原 owner 兑现
         */
        done();
    }
}

void Reactor::_SealMembers()
{
    std::lock_guard<std::mutex> lock(m_membersMutex);
    // 封口和清链使用同一事务，晚 Wake 不能在关闭期间重新入链。
    m_sealed.store(true);
    while (m_dirtyHead != 0) {
        auto& entry = m_conns.at(m_dirtyHead);
        m_dirtyHead = std::exchange(entry.next, 0);
        entry.queued = false;
    }
    m_dirtyTail = 0;
}

bool Reactor::SealServiceOnOwner(std::function<void()> on_done)
{
    const auto seal_delay = m_impl->DelayCount(DelayPoint::Seal);
    if (seal_delay > 0) {

        /**
         * owner 线程在 coroutine hook 覆盖下，用原始 nanosleep 避免 hook 断言。
         */
        timespec ts{};
        ts.tv_sec = seal_delay / 1000;
        ts.tv_nsec = (seal_delay % 1000) * 1000000L;
        (void)::syscall(SYS_nanosleep, &ts, nullptr);
    }
    _SealMembers();

    /**
     * 幂等：重试/重复调用仍完成剩余 conns 与 pending 收口（ShutdownOwner 幂等），
     * 不因第一次中途异常而丢掉未兑现责任。
     */
    boost::system::error_code ignored;
    for (auto& listener : m_listeners) {
        listener->desc.cancel(ignored);
        listener->desc.close(ignored);
    }
    {
        std::lock_guard<std::mutex> lock(m_connect_mutex);
        for (const auto& entry : m_connects) {
            CancelConnectOnOwner(*entry.second);
        }
    }

    /**
     * 逐个 owner 结算后再从 registry erase：先 erase/先 closed 会丢未兑现的
     * OnWrite/OnClose 责任。ShutdownOwner 分阶段幂等，异常可由重试续做。
     */
    for (;;) {
        std::shared_ptr<Connection> core;
        std::uint64_t id = 0;
        {
            std::lock_guard<std::mutex> lock(m_membersMutex);
            if (m_conns.empty()) {
                break;
            }
            auto it = m_conns.begin();
            id = it->first;
            core = it->second.core;
        }
        core->ShutdownOwner(std::make_error_code(std::errc::operation_canceled));
        if (!core->Released()) {
            // 留在登记册中，重试完成后才能确认本 owner 的回执。
            return false;
        }
        bool erased = false;
        {
            std::lock_guard<std::mutex> lock(m_membersMutex);
            const auto it = m_conns.find(id);
            if (it != m_conns.end() && it->second.core == core) {
                m_conns.erase(it);
                erased = true;
            }
        }
        if (erased) {
            m_impl->RemoveConnection();
        }
    }
    if (m_pending_connect_callbacks == 0) {
        on_done();
    } else {

        /**
         * 等 cancel completion 在原 owner 交付 OnConnect(canceled) 后再完成 seal。
         */
        m_on_pending_zero = std::move(on_done);
    }
    return true;
}

void Reactor::StopAcceptingOnOwner()
{

    /**
     * 接收域独立封口：撤该 owner 的全部 listener 并物理关闭 fd。cancel 先让
     * pending async_wait 以 operation_aborted 返回（arm 时已复位 armed，不再
     * 重挂），close 即物理停用；失败不抛，fd 关闭责任在此兑现。
     */
    boost::system::error_code ignored;
    for (auto& listener : m_listeners) {
        listener->desc.cancel(ignored);
        listener->desc.close(ignored);
    }

    /**
     * 保留不可变地址元数据，避免与启动控制线程读取地址快照并发擦除；
     * 物理 fd 已关闭，最终解绑后由 FinalizeControl 释放对象。
     * 物理关闭确认后才置位：AcceptingStopped()==true 等价于本代 listener 全部
     * 真实关闭（并行路径：控制域同代解绑收口亦调用 MarkAcceptStopDone）。
     */
    m_impl->MarkAcceptStopDone();
}

std::error_code Reactor::FinalizeControl()
{
    _SealMembers();
    boost::system::error_code ignored;
    for (auto& listener : m_listeners) {
        listener->desc.close(ignored);
    }
    m_listeners.clear();

    /**
     * 已解绑的回调可能仍持有 ConnectOp，不能靠操作析构来关闭 fd。
     */
    decltype(m_connects) connects;
    {
        std::lock_guard<std::mutex> lock(m_connect_mutex);
        connects.swap(m_connects);
        m_impl->ReleaseConnects(connects.size());
    }
    for (const auto& entry : connects) {
        auto& op = *entry.second;
        op.m_timer.reset();
        op.m_descriptor.reset();
        (void)op.m_delivery_fd.Close();
        op.m_dialReservation.Reset();
        op.Seal(true);
    }
    // 同步解绑后由控制域独占收口。每条连接实际关闭后才移除登记。
    for (;;) {
        std::shared_ptr<Connection> core;
        std::uint64_t id;
        {
            std::lock_guard<std::mutex> lock(m_membersMutex);
            if (m_conns.empty()) {
                break;
            }
            const auto it = m_conns.begin();
            id = it->first;
            core = it->second.core;
        }
        core->CancelControl();
        if (!core->Released()) {
            return std::make_error_code(std::errc::resource_unavailable_try_again);
        }
        bool erased = false;
        {
            std::lock_guard<std::mutex> lock(m_membersMutex);
            erased = m_conns.erase(id) > 0;
        }
        if (erased) {
            m_impl->RemoveConnection();
        }
    }
    return {};
}

void Reactor::ReleaseDriver()
{

    /**
     * 必须在 FinalizeControl 之后、解绑成功之后调用；此后不再访问 context。
     */
    std::lock_guard<std::mutex> lock(m_driver_mutex);
    m_driver.reset();
}

void Reactor::TrackConnect(const std::shared_ptr<ConnectOp>& op)
{
    std::lock_guard<std::mutex> lock(m_connect_mutex);
    m_connects.emplace(op->Id(), op);
}

void Reactor::RemoveConnect(std::uint64_t id)
{
    std::lock_guard<std::mutex> lock(m_connect_mutex);
    if (m_connects.erase(id)) {
        m_impl->ReleaseConnects(1);
    }
}

void Reactor::RetireConnect(ConnectOp& op)
{
    {
        std::lock_guard<std::mutex> lock(op.m_mutex);
        if (!op.m_owner_finished || op.m_receive_pending) {
            return;
        }
    }
    RemoveConnect(op.Id());
}

void Reactor::SealConnectWaiters()
{

    /* 封口后不会新增操作。按 ID 逐条取引用，允许 waiter 归还额度，也不持锁通知。 */
    std::uint64_t id = 0;
    for (;;) {
        std::shared_ptr<ConnectOp> op;
        {
            std::lock_guard<std::mutex> lock(m_connect_mutex);
            const auto next = m_connects.upper_bound(id);
            if (next == m_connects.end()) {
                return;
            }
            id = next->first;
            op = next->second;
        }
        op->Seal();
    }
}

void Reactor::RequestConnectCancel(const std::shared_ptr<ConnectOp>& op)
{
    auto self = shared_from_this();
    if (!(m_wakeHooks && m_wakeHooks->TakeFault(FaultPoint::CancelPost))
        && TryPost([self, op] { self->CancelConnectOnOwner(*op); })) {
        return;
    }

    /**
     * 即使取消命令投递失败，owner 的下一轮 tick 也能看到持久取消请求。
     */
    m_connect_cancel_pending.store(true);
    std::lock_guard<std::mutex> lock(m_driver_mutex);
    if (m_driver) {
        m_driver->Wake();
    }
}

void Reactor::CancelConnectOnOwner(ConnectOp& op)
{
    boost::system::error_code ignored;
    if (op.m_timer && op.m_delivery_fd.Get() < 0) {

        /**
         * 只撤销拨号起点的测试计时器。交付计时器保留 fd，供故障测试验证解绑后的物理回收。
         */
        op.m_timer.reset();
    }
    if (op.m_descriptor) {
        op.m_descriptor->cancel(ignored);
    }
}

std::shared_ptr<ConnectOp> Reactor::FindConnectForTest(std::uint64_t id)
{
    std::lock_guard<std::mutex> lock(m_connect_mutex);
    const auto it = m_connects.find(id);
    return it == m_connects.end() ? nullptr : it->second;
}

void Reactor::InspectConnectsForTest(EngineTestSnapshot& snapshot)
{
    std::lock_guard<std::mutex> lock(m_connect_mutex);
    for (const auto& entry : m_connects) {
        if (!entry.second->InspectForTest().m_done) {
            ++snapshot.m_pendingConnects;
        }
    }
}

void Reactor::ResumeMainAccept()
{
    auto main = m_impl->MainReactor();
    if (main) {
        (void)main->TryPost([main] { main->ArmAcceptAll(); });
    }
}

std::size_t Reactor::DirtyCount()
{
    std::lock_guard<std::mutex> lock(m_membersMutex);
    std::size_t count = 0;
    for (auto id = m_dirtyHead; id != 0; id = m_conns.at(id).next) {
        ++count;
    }
    return count;
}

int Reactor::FirstConnFd()
{
    std::lock_guard<std::mutex> lock(m_membersMutex);
    for (auto& entry : m_conns) {
        return entry.second.core->Fd();
    }
    return -1;
}

// clang-format off
}
// clang-format on
