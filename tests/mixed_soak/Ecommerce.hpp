#pragma once

#include "Support.hpp"
#include <array>
#include <fstream>
#include <sstream>

class Ecommerce {
public:
    explicit Ecommerce(const Args& args) :
        args_(args),
        events_(args.evidence / "orders.tsv")
    {
        Check(events_.good(), "order_evidence_open");
    }

    void Setup()
    {
        auto accept = web_host_.Acceptor();
        caller_ = RpcClient(web_host_, "shop-gateway");
        owner_ = RpcClient(rpc_host_, "shop-orders");
        rpc_ = RpcServer(rpc_host_, owner_);
        db_ = Mongo(args_.mongo_port);
        orders_ = Take(Take(db_->GetDatabase("mixed_shop"), "shop_db")->GetCollection("orders"), "shop_orders");
        cache_ = Redis(web_host_, args_.redis_port);
        Check(turns_->TryWrite(true) == 0, "order_fixture_token_seed");
        Take(
            rpc_->RegisterRpc(
                "mixed/shop",
                [this](rpc::Request req) -> result<rpc::Response> {
                    try {
                        ++rpc_calls_;
                        const auto& bytes = req.Payload();
                        auto answer = bbt_co_await Handle(std::string(bytes.begin(), bytes.end()));
                        return Reply(req, answer);
                    } catch (const std::exception& e) {
                        std::cerr << "ORDER_HANDLER_FAIL " << e.what() << '\n';
                        return result<rpc::Response>::err(MakeError(ErrorCode::RemoteError, e.what()));
                    }
                }),
            "shop_route");
        rpc_host_.Start(true);
        Take(rpc_->Start(), "shop_rpc_start");
        endpoint_ = "tcp://127.0.0.1:" + std::to_string(Take(rpc_->LocalAddress(), "shop_rpc_port").Port());
        web_ = Take(
            http::Server::Create(
                accept,
                [this](IncomingCallContext, http::IncomingRequest req) {
                    ++http_calls_;
                    auto res = bbt_co_await caller_->Call(endpoint_, RpcRequest("shop", ++wire_id_, req.body), Until());
                    if (!res) {
                        std::cerr << "SHOP_RPC_FAIL " << res.error().message << '\n';
                        return result<http::Response>::err(res.error());
                    }
                    const auto& bytes = res.value().Payload();
                    if (req.target == "/delayed") {
                        auto gate = std::atomic_load(&gate_);
                        Check(gate != nullptr, "shop_gate_present");
                        bbt_co_await gate->Hold();
                    }
                    return result<http::Response>::ok({200, {}, std::string(bytes.begin(), bytes.end())});
                },
                {}),
            "shop_http_server");
        web_host_.Start(true);
        Take(web_->Start(), "shop_http_start");
        browser_ = HttpClient(web_host_, web_host_.Port());
    }

    bbt_co_async int Run()
    {
        Take(bbt_co_await cache_->Connect(Until()), "shop_redis_connect");
        const auto start = Clock::now();
        const auto deadline = start + std::chrono::seconds(args_.seconds);
        std::vector<std::size_t> windows((args_.seconds + 4) / 5);
        std::cout << "WINDOW_BEGIN ecommerce seconds=" << args_.seconds << '\n';
        while (Clock::now() < deadline) {
            bbt_co_await Wave(expected_.size());
            const auto now = Clock::now();
            if (now < deadline)
                ++windows[static_cast<std::size_t>((now - start) / 5s)];
            if (now < deadline)
                bbt_co_await Pause(75ms);
        }
        for (std::size_t i = 0; i < windows.size(); ++i) {
            std::cout << "WINDOW ecommerce bin=" << i << " wave_delta=" << windows[i] << '\n';
            Check(windows[i] > 0, "order_window_progress");
        }
        std::cout << "WINDOW_END ecommerce elapsed_ms="
                  << std::chrono::duration_cast<std::chrono::milliseconds>(Clock::now() - start).count()
                  << " http=" << http_calls_ << " rpc=" << rpc_calls_ << " redis=" << redis_ops_
                  << " mongo=" << mongo_ops_ << '\n';
        bbt_co_await StopUnderLoad();
        bbt_co_await Reconcile();
        events_.flush();
        Check(events_.good(), "order_evidence_write");
        if (args_.negative) {
            std::cout << "ASSERT order_inventory_conservation wave=0 before=0 after=1 paid=2\n";
            return 17;
        }
        return 0;
    }

    bbt_co_async void Shutdown()
    {
        Take(browser_->Shutdown(Until().deadline), "shop_http_client_shutdown");
        Take(web_->Shutdown(Until().deadline), "shop_http_server_shutdown");
        Take(bbt_co_await rpc_->Shutdown(Until().deadline), "shop_rpc_server_shutdown");
        Check(turns_->size() == 1, "order_fixture_token_returned");
        turns_->Close();
        Take(bbt_co_await caller_->Shutdown(Until().deadline), "shop_rpc_client_shutdown");
        Take(bbt_co_await owner_->Shutdown(Until().deadline), "shop_rpc_owner_shutdown");
        Take(cache_->Shutdown(Until().deadline), "shop_redis_shutdown");
        Take(db_->Shutdown(Until().deadline), "shop_mongo_shutdown");
        const auto s = web_->Stats();
        const auto c = browser_->Stats();
        const auto r = rpc_->Stats();
        Check(
            s.tasks == 0 && s.sessions == 0 && s.inflight == 0 && c.budget == 0 && c.waiting == 0
                && r.active_connections == 0 && r.retiring_connections == 0 && r.service.inflight == 0
                && r.service.queued == 0,
            "shop_responsibilities_zero");
        std::cout << "SETTLED ecommerce http=0 rpc=0 redis_shutdown=ok mongo_shutdown=ok\n";
    }

    void Finish()
    {
        web_host_.VerifyClosed();
        rpc_host_.VerifyClosed();
    }

private:
    /**
     * @brief 对账行依次保存订单 ID 和持久化的 `buyer:state`。
     */
    using Row = std::pair<std::string, std::string>;

    struct Expected {
        std::string sku;
        std::array<Row, 3> orders;
        std::string rejected;
    };

    using Turns = decltype(co::Chan<bool, 1>());

    struct ReturnTurn {
        const Turns& turns;

        ~ReturnTurn()
        {
            if (turns->TryWrite(true) != 0) {
                std::cerr << "FAIL order_fixture_token_return\n";
                std::terminate();
            }
        }
    };

    struct Release {
        std::shared_ptr<Gate>& slot;
        std::shared_ptr<Gate> gate;

        ~Release()
        {
            gate->Release();
            std::atomic_store(&slot, std::shared_ptr<Gate>{});
        }
    };

    static std::string StockKey(const std::string& sku) { return "shop.stock." + sku; }

    static auto Id(const std::string& order) { return Doc("{\"_id\":\"" + order + "\"}"); }

    static auto Record(const std::string& order, const std::string& sku, const std::string& value)
    {
        return Doc("{\"_id\":\"" + order + "\",\"sku\":\"" + sku + "\",\"value\":\"" + value + "\"}");
    }

    bbt_co_async std::string Stock(const std::string& sku)
    {
        ++redis_ops_;
        auto stock = Take(bbt_co_await cache_->Get(StockKey(sku), Until()), "shop_stock_read");
        Check(stock && (*stock == "0" || *stock == "1" || *stock == "2"), "shop_stock_range");
        return *stock;
    }

    bbt_co_async void SetStock(const std::string& sku, const std::string& value)
    {
        ++redis_ops_;
        Take(bbt_co_await cache_->Set(StockKey(sku), value, Until()), "shop_stock_write");
    }

    bbt_co_async std::optional<mongo::Document> Read(const std::string& id)
    {
        ++mongo_ops_;
        return Take(bbt_co_await orders_->FindOne(Id(id), Until()), "shop_order_read");
    }

    /**
     * @brief 仅在测试夹具内串行化 Redis/Mongo 双存储更新，不提供分布式事务。
     *        写入超时不会自动重试。
     */
    bbt_co_async std::string Handle(const std::string& input)
    {
        std::istringstream fields(input);
        std::string op, sku, id, buyer;
        fields >> op >> sku >> id >> buyer;
        if (op == "browse") {
            ++redis_ops_;
            Take(bbt_co_await cache_->Incr("shop.views." + sku, Until()), "shop_hot_product_view");
            return bbt_co_await Stock(sku);
        }
        if (op == "race") {
            ++contenders_;
            bbt_co_await Await([&] { return contenders_ == 3; }, "shop_contenders_overlapped");
            op = "submit";
        }

        /* 收到令牌即取得本轮执行权；CoMutex 的定时等待被唤醒不代表已持锁。 */
        bool token = false;
        const auto rc = bbt_co_await turns_->TryRead(token, 1500);

        if (rc != 0) {
            std::cerr << "SHOP_TURN_FAIL rc=" << rc << " op=" << op << " sku=" << sku << " id=" << id << '\n';
        }
        Check(rc == 0 && token, "fixture_order_serialization");
        ReturnTurn guard{turns_};
        if (op == "stock") {
            bbt_co_await SetStock(sku, "2");
            return "2";
        }
        auto actual = bbt_co_await Read(id);
        std::string state;
        if (actual) {
            for (const char* candidate : {"pending", "paid", "cancelled"}) {
                if (Record(id, sku, buyer + ":" + candidate).Bytes() == actual->Bytes())
                    state = candidate;
            }
            if (state.empty())
                return "conflict";
        }
        if (op == "query")
            return actual ? state : "missing";
        if (op == "submit") {
            if (actual)
                return state;
            auto stock = bbt_co_await Stock(sku);
            if (stock == "0")
                return "soldout";
            ++mongo_ops_;
            Take(bbt_co_await orders_->InsertOne(Record(id, sku, buyer + ":pending"), Until()), "shop_order_insert");
            bbt_co_await SetStock(sku, std::to_string(std::stoi(stock) - 1));
            return "pending";
        }
        Check(state == "pending" && (op == "pay" || op == "cancel"), "fixture_transition");
        const std::string next = op == "pay" ? "paid" : "cancelled";
        auto update = Doc("{\"$set\":{\"value\":\"" + buyer + ":" + next + "\"}}");
        ++mongo_ops_;
        Take(bbt_co_await orders_->UpdateOne(Id(id), update, Until()), "shop_order_update");
        if (op == "cancel") {
            auto stock = bbt_co_await Stock(sku);
            bbt_co_await SetStock(sku, std::to_string(std::stoi(stock) + 1));
        }
        return next;
    }

    bbt_co_async std::string Send(const std::string& message)
    {
        auto res = Take(bbt_co_await browser_->Post("/shop", {message, "text/plain"}, {}, Until()), "shop_http_post");
        Check(res.status_code == 200, "shop_http_status");
        return res.body;
    }

    bbt_co_async void TimeoutAndRetry(const std::string& sku, const std::string& order)
    {
        auto gate = std::make_shared<Gate>();
        std::atomic_store(&gate_, gate);
        std::optional<result<http::Response>> timed;
        const auto request = "submit " + sku + " " + order + " buyer3";
        Task delayed([&] {
            http::RequestOptions opts;
            opts.SetReadTimeout(180ms);
            timed = bbt_co_await browser_->Post("/delayed", {request, "text/plain"}, opts, Until());
        });
        Release release{gate_, gate};
        bbt_co_await Await([&] { return gate->entered.load(); }, "ecommerce_committed_gate");
        Check((bbt_co_await Send("browse " + sku)) == "0" && !gate->released.load(), "shop_fault_health");
        bbt_co_await delayed.Join();
        Check(
            timed && !*timed && timed->error().code == ErrorCode::OutcomeUnknown
                && timed->error().request_phase == RequestPhase::RequestCommitted,
            "shop_timeout_phase");
        auto actual = bbt_co_await Read(order);
        Check(
            actual && actual->Bytes() == Record(order, sku, "buyer3:pending").Bytes() && !gate->released.load(),
            "shop_timeout_persisted");
        gate->Release();
        Check((bbt_co_await Send(request)) == "pending", "shop_same_key_recovery");
        events_ << sku << '\t' << order << "\tOutcomeUnknown\tRequestCommitted\tpersisted\thealth_during\trecovered\n";
        ++timeouts_;
    }

    bbt_co_async void Wave(std::size_t n)
    {
        const auto sku = std::to_string(args_.seed) + "-" + std::to_string(n);
        Check((bbt_co_await Send("stock " + sku)) == "2" && (bbt_co_await Send("browse " + sku)) == "2", "shop_browse");
        std::array<std::string, 3> id, request, answer;
        for (std::size_t i = 0; i < 3; ++i) {
            id[i] = sku + "-" + std::to_string(i);
            request[i] = " " + sku + " " + id[i] + " buyer" + std::to_string(i);
        }
        std::array<std::unique_ptr<Task>, 3> tasks;
        contenders_ = 0;
        for (std::size_t i = 0; i < 3; ++i)
            tasks[i] = std::make_unique<Task>([&, i] { answer[i] = bbt_co_await Send("race" + request[i]); });
        for (auto& task : tasks)
            bbt_co_await task->Join();
        std::vector<std::size_t> won;
        std::string rejected;
        for (std::size_t i = 0; i < 3; ++i) {
            if (answer[i] == "pending")
                won.push_back(i);
            else {
                Check(answer[i] == "soldout", "shop_oversell_response");
                rejected = id[i];
            }
        }
        Check(won.size() == 2 && (bbt_co_await Send("browse " + sku)) == "0", "shop_oversell_bound");
        const auto paid = won[0], cancelled = won[1];
        Check((bbt_co_await Send("query" + request[paid])) == "pending", "shop_pending_query");
        Check((bbt_co_await Send("submit" + request[paid])) == "pending", "shop_duplicate_submit");
        Check((bbt_co_await Send("submit " + sku + " " + id[paid] + " other")) == "conflict", "shop_same_id_conflict");
        Check((bbt_co_await Send("pay" + request[paid])) == "paid", "shop_payment");
        Check(
            (bbt_co_await Send("cancel" + request[cancelled])) == "cancelled"
                && (bbt_co_await Send("browse " + sku)) == "1",
            "shop_release");
        const auto third = sku + "-3";
        const auto third_args = " " + sku + " " + third + " buyer3";
        if (n % 16 == 0)
            bbt_co_await TimeoutAndRetry(sku, third);
        else
            Check((bbt_co_await Send("submit" + third_args)) == "pending", "shop_reallocate");
        Check((bbt_co_await Send("pay" + third_args)) == "paid", "shop_reallocated_payment");
        Check(
            (bbt_co_await Send("query" + request[paid])) == "paid"
                && (bbt_co_await Send("query" + request[cancelled])) == "cancelled"
                && (bbt_co_await Send("query" + third_args)) == "paid",
            "shop_final_query");
        expected_.push_back(
            {sku,
             {{{id[paid], "buyer" + std::to_string(paid) + ":paid"},
               {id[cancelled], "buyer" + std::to_string(cancelled) + ":cancelled"},
               {third, "buyer3:paid"}}},
             rejected});
        events_ << sku << '\t' << id[paid] << "\tpaid\t" << id[cancelled] << "\tcancelled\t" << rejected
                << "\tsoldout\t" << third << "\treallocated_paid\n";
    }

    bbt_co_async void Reconcile()
    {
        Check(!expected_.empty() && timeouts_ > 0, "shop_nonempty_fault_and_work");
        std::size_t paid = 0, cancelled = 0;
        for (const auto& wave : expected_) {
            std::size_t reserved = 0;
            for (const auto& [id, value] : wave.orders) {
                auto actual = bbt_co_await Read(id);
                Check(actual.has_value(), "order_reconciliation_missing_record");
                Check(actual->Bytes() == Record(id, wave.sku, value).Bytes(), "order_reconciliation_record_bytes");
                if (value.find(":paid") != std::string::npos) {
                    ++paid;
                    ++reserved;
                } else
                    ++cancelled;
            }
            Check(!(bbt_co_await Read(wave.rejected)), "order_reconciliation_rejected_record");
            const auto before = bbt_co_await Stock(wave.sku);
            Check(reserved + std::stoul(before) == 2, "order_reconciliation_inventory");
            if (args_.negative && &wave == &expected_.front()) {
                Check(reserved == 2 && before == "0", "order_inventory_negative_precondition");

                /**
                 * 反例只允许这个隔离的库存键偏离；后续波次和集合总数仍须对账。
                 */
                bbt_co_await SetStock(wave.sku, "1");

                const auto after = bbt_co_await Stock(wave.sku);
                Check(after == "1", "order_inventory_negative_wrong_delta");
                events_ << wave.sku << "\tinventory_negative\t" << before << '\t' << after << '\t' << reserved << '\n';
            } else {
                events_ << wave.sku << "\treconciled\n";
            }
        }
        const auto count = Take(bbt_co_await orders_->CountDocuments(Doc("{}"), Until()), "shop_count");
        Check(count == paid + cancelled, "order_reconciliation_count");
        std::cout << "RECONCILED waves=" << expected_.size() << " paid=" << paid << " cancelled=" << cancelled
                  << " stored=" << count << " committed_timeouts=" << timeouts_ << '\n';
    }

    bbt_co_async void StopUnderLoad()
    {
        auto gate = std::make_shared<Gate>();
        std::atomic_store(&gate_, gate);
        std::optional<result<http::Response>> stopped;
        auto message = "browse " + expected_.back().sku;
        Task client([&] { stopped = bbt_co_await browser_->Post("/delayed", {message, "text/plain"}, {}, Until()); });
        Release release{gate_, gate};
        bbt_co_await Await([&] { return gate->entered.load(); }, "shop_stop_entered");
        const auto inflight = web_->Stats().inflight;
        Check(inflight > 0 && browser_->Stats().active > 0, "shop_stop_inflight");
        Take(web_->Close(), "shop_stop_server");
        gate->Release();
        bbt_co_await client.Join();
        Check(
            stopped && !*stopped && stopped->error().code == ErrorCode::OutcomeUnknown
                && stopped->error().request_phase == RequestPhase::RequestCommitted,
            "shop_stop_terminal");
        std::cout << "STOP ecommerce http_inflight=" << inflight << " terminal=OutcomeUnknown\n";
    }

    const Args& args_;
    std::ofstream events_;
    std::vector<Expected> expected_;
    std::size_t timeouts_{0};
    std::atomic_uint64_t wire_id_{0}, http_calls_{0}, rpc_calls_{0}, redis_ops_{0}, mongo_ops_{0};
    std::atomic_uint contenders_{0};
    std::shared_ptr<Gate> gate_;
    EngineHost web_host_, rpc_host_;
    Turns turns_ = co::Chan<bool, 1>();
    std::shared_ptr<http::Client> browser_;
    std::shared_ptr<http::Server> web_;
    std::shared_ptr<rpc::CoRpcServer> rpc_;
    std::shared_ptr<rpc::CoRpcClient> owner_, caller_;
    std::shared_ptr<mongo::MongoClient> db_;
    std::shared_ptr<mongo::Collection> orders_;
    std::shared_ptr<redis::CoRedisPool> cache_;
    std::string endpoint_;
};
