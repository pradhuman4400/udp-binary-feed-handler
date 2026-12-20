#pragma once

#include <algorithm>
#include <cstdint>
#include <deque>
#include <functional>
#include <map>
#include <unordered_map>
#include <vector>

#include "feed/order_command.hpp"
#include "tick_generator.hpp"

namespace feed::sim {

enum class ConsistentMode : uint8_t {
    // Real exchange L3 ITCH stream: 'A'/'U' never cross; 'E' executes FIFO head.
    // Exercises all 6 message types (S, A, X, U, E, P) with rejected=0, untracked=0.
    ExchangeL3 = 0,
    // Order-entry stream: aggressive 'A'/'U' cross the book directly (no 'E'),
    // driving FlatTickOrderBook's matching engine with exact trade count/qty parity.
    CrossingMatch = 1,
};

struct RefOrder {
    uint64_t order_id{0};
    int64_t price_ticks{0};
    uint32_t qty{0};
    Side side{Side::Buy};
    bool operator==(const RefOrder&) const noexcept = default;
};

struct RefLevel {
    int64_t price_ticks{0};
    uint64_t total_qty{0};
    std::vector<RefOrder> orders;
    bool operator==(const RefLevel&) const noexcept = default;
};

struct RefBookSnapshot {
    uint64_t bid_total_qty{0};
    uint64_t ask_total_qty{0};
    std::size_t total_orders{0};
    std::vector<RefLevel> bids;  // Descending price
    std::vector<RefLevel> asks;  // Ascending price
};

// Independent ground-truth FIFO L3 reference book (std::map + std::deque).
// Intentionally shares zero code with FlatTickOrderBook so snapshot comparisons
// validate the real engine without circularity.
class ReferenceBook {
public:
    bool has_bid() const noexcept { return !bids_.empty(); }
    bool has_ask() const noexcept { return !asks_.empty(); }
    int64_t best_bid() const noexcept { return bids_.begin()->first; }
    int64_t best_ask() const noexcept { return asks_.begin()->first; }
    std::size_t active_orders() const noexcept { return live_ids_.size(); }
    uint64_t trade_count() const noexcept { return trades_; }
    uint64_t traded_qty() const noexcept { return traded_qty_; }

    void add_resting(uint64_t id, Side side, int64_t price_ticks, uint32_t qty) {
        if (side == Side::Buy) {
            bids_[price_ticks].push_back(RefOrder{id, price_ticks, qty, side});
        } else {
            asks_[price_ticks].push_back(RefOrder{id, price_ticks, qty, side});
        }
        const std::size_t pos = live_ids_.size();
        live_ids_.push_back(id);
        index_.emplace(id, Loc{side, price_ticks, pos});
    }

    // Matches incoming aggressive order against resting opposite FIFO queue,
    // resting any unfilled remainder at price_ticks.
    void add_with_match(uint64_t id, Side side, int64_t price_ticks, uint32_t qty) {
        uint32_t remaining = qty;
        if (side == Side::Buy) {
            while (remaining > 0 && !asks_.empty() && asks_.begin()->first <= price_ticks) {
                auto it = asks_.begin();
                auto& q = it->second;
                while (remaining > 0 && !q.empty()) {
                    RefOrder& maker = q.front();
                    const uint32_t fill = std::min(remaining, maker.qty);
                    ++trades_;
                    traded_qty_ += fill;
                    remaining -= fill;
                    maker.qty -= fill;
                    if (maker.qty == 0) {
                        remove_from_index(maker.order_id);
                        q.pop_front();
                    }
                }
                if (q.empty()) {
                    asks_.erase(it);
                }
            }
        } else {
            while (remaining > 0 && !bids_.empty() && bids_.begin()->first >= price_ticks) {
                auto it = bids_.begin();
                auto& q = it->second;
                while (remaining > 0 && !q.empty()) {
                    RefOrder& maker = q.front();
                    const uint32_t fill = std::min(remaining, maker.qty);
                    ++trades_;
                    traded_qty_ += fill;
                    remaining -= fill;
                    maker.qty -= fill;
                    if (maker.qty == 0) {
                        remove_from_index(maker.order_id);
                        q.pop_front();
                    }
                }
                if (q.empty()) {
                    bids_.erase(it);
                }
            }
        }
        if (remaining > 0) {
            add_resting(id, side, price_ticks, remaining);
        }
    }

    bool lookup(uint64_t id, RefOrder& out) const noexcept {
        const auto it = index_.find(id);
        if (it == index_.end()) return false;
        const Loc loc = it->second;
        if (loc.side == Side::Buy) {
            const auto lvl = bids_.find(loc.price_ticks);
            if (lvl == bids_.end()) return false;
            for (const auto& o : lvl->second) {
                if (o.order_id == id) {
                    out = o;
                    return true;
                }
            }
        } else {
            const auto lvl = asks_.find(loc.price_ticks);
            if (lvl == asks_.end()) return false;
            for (const auto& o : lvl->second) {
                if (o.order_id == id) {
                    out = o;
                    return true;
                }
            }
        }
        return false;
    }

    // Reduces resting order qty (preserving FIFO priority) or removes it when qty >= current.
    void reduce_or_remove(uint64_t id, uint32_t reduce_shares) {
        const auto it = index_.find(id);
        if (it == index_.end()) return;
        const Loc loc = it->second;
        auto apply = [&](auto& side_map) {
            auto lvl = side_map.find(loc.price_ticks);
            if (lvl == side_map.end()) return;
            auto& q = lvl->second;
            for (auto oit = q.begin(); oit != q.end(); ++oit) {
                if (oit->order_id == id) {
                    if (reduce_shares == 0 || reduce_shares >= oit->qty) {
                        q.erase(oit);
                        remove_from_index(id);
                    } else {
                        oit->qty -= reduce_shares;
                    }
                    break;
                }
            }
            if (q.empty()) {
                side_map.erase(lvl);
            }
        };
        if (loc.side == Side::Buy) {
            apply(bids_);
        } else {
            apply(asks_);
        }
    }

    uint64_t random_live_id(SplitMix64& rng) const noexcept {
        return live_ids_[static_cast<std::size_t>(rng.next() % live_ids_.size())];
    }

    RefOrder front_order(Side side) const {
        return (side == Side::Buy) ? bids_.begin()->second.front()
                                   : asks_.begin()->second.front();
    }

    RefBookSnapshot snapshot() const {
        RefBookSnapshot snap;
        snap.total_orders = live_ids_.size();
        for (const auto& [px, q] : bids_) {
            RefLevel lvl;
            lvl.price_ticks = px;
            lvl.orders.reserve(q.size());
            for (const auto& o : q) {
                lvl.total_qty += o.qty;
                lvl.orders.push_back(o);
            }
            snap.bid_total_qty += lvl.total_qty;
            snap.bids.push_back(std::move(lvl));
        }
        for (const auto& [px, q] : asks_) {
            RefLevel lvl;
            lvl.price_ticks = px;
            lvl.orders.reserve(q.size());
            for (const auto& o : q) {
                lvl.total_qty += o.qty;
                lvl.orders.push_back(o);
            }
            snap.ask_total_qty += lvl.total_qty;
            snap.asks.push_back(std::move(lvl));
        }
        return snap;
    }

private:
    struct Loc {
        Side side{Side::Buy};
        int64_t price_ticks{0};
        std::size_t live_pos{0};
    };

    void remove_from_index(uint64_t id) noexcept {
        const auto it = index_.find(id);
        if (it == index_.end()) return;
        const std::size_t pos = it->second.live_pos;
        const std::size_t last = live_ids_.size() - 1;
        if (pos != last) {
            const uint64_t moved_id = live_ids_[last];
            live_ids_[pos] = moved_id;
            index_[moved_id].live_pos = pos;
        }
        live_ids_.pop_back();
        index_.erase(it);
    }

    std::map<int64_t, std::deque<RefOrder>, std::greater<int64_t>> bids_;
    std::map<int64_t, std::deque<RefOrder>> asks_;
    std::unordered_map<uint64_t, Loc> index_;
    std::vector<uint64_t> live_ids_;
    uint64_t trades_{0};
    uint64_t traded_qty_{0};
};

// Exchange-consistent single-symbol ITCH generator backed by ReferenceBook.
// Guarantees zero rejects and zero untracked refs on FlatTickOrderBook, plus
// full order-for-order FIFO BookSnapshot parity.
class ConsistentTickGenerator {
public:
    static constexpr uint32_t kTickDivisor = 100;  // 1 cent = 100 in 1e-4 fixed-point.
    static constexpr int64_t kMinTick = 18000;
    static constexpr int64_t kMaxTick = 19000;

    explicit ConsistentTickGenerator(uint64_t total_messages,
                                     ConsistentMode mode = ConsistentMode::ExchangeL3,
                                     uint64_t seed = 0xC0FFEE42ULL,
                                     uint16_t stock_locate = 1,
                                     const char* ticker = "AAPL") noexcept
        : total_messages_(total_messages),
          mode_(mode),
          rng_(seed),
          locate_(stock_locate),
          stock_(make_stock(ticker)) {}

    [[nodiscard]] bool has_next() const noexcept { return generated_ < total_messages_; }
    [[nodiscard]] const ReferenceBook& reference_book() const noexcept { return book_; }
    [[nodiscard]] ConsistentMode mode() const noexcept { return mode_; }

    [[nodiscard]] OrderCommand next() {
        OrderCommand cmd{};
        const uint64_t seq = generated_ + 1;
        cmd.seq_num = seq;
        cmd.timestamp_ns = timestamp_ns_;
        timestamp_ns_ += 250 + (rng_.next() % 1500);
        cmd.tracking_number = static_cast<uint16_t>(seq & 0xFFFFu);
        cmd.stock_locate = locate_;

        // Session open/close bookends.
        if (seq == 1) {
            cmd.kind = MsgKind::SystemEvent;
            cmd.event_code = 'O';
            cmd.stock_locate = 0;
            ++generated_;
            return cmd;
        }
        if (seq == 2 && total_messages_ >= 6) {
            cmd.kind = MsgKind::SystemEvent;
            cmd.event_code = 'Q';
            cmd.stock_locate = 0;
            ++generated_;
            return cmd;
        }
        if (seq == total_messages_ && total_messages_ >= 4) {
            cmd.kind = MsgKind::SystemEvent;
            cmd.event_code = 'C';
            cmd.stock_locate = 0;
            ++generated_;
            return cmd;
        }

        // Keep mid drifting gently inside [18100, 18900] ticks.
        const int64_t drift = static_cast<int64_t>(rng_.next() % 3) - 1;
        mid_tick_ = std::clamp<int64_t>(mid_tick_ + drift, 18200, 18800);

        const bool have_orders = book_.active_orders() > 0;
        const bool too_few = book_.active_orders() < 40;
        const uint64_t roll = rng_.next() % 100;

        if (!have_orders || too_few || roll < 45) {
            return emit_add(cmd);
        }

        if (mode_ == ConsistentMode::ExchangeL3) {
            if (roll < 65) {
                return emit_cancel(cmd);
            }
            if (roll < 82) {
                return emit_replace(cmd);
            }
            if (roll < 95) {
                return emit_execute(cmd);
            }
            return emit_trade_print(cmd);
        } else {
            // CrossingMatch mode: aggressive Adds/Replaces match directly on the book.
            if (roll < 70) {
                return emit_cancel(cmd);
            }
            if (roll < 90) {
                return emit_replace(cmd);
            }
            return emit_add(cmd, /*force_cross=*/true);
        }
    }

private:
    int64_t pick_non_crossing_tick(Side side) noexcept {
        const int64_t spread = 1 + static_cast<int64_t>(rng_.next() % 15);
        int64_t px = (side == Side::Buy) ? (mid_tick_ - spread) : (mid_tick_ + spread);
        if (side == Side::Buy && book_.has_ask()) {
            px = std::min(px, book_.best_ask() - 1);
        }
        if (side == Side::Sell && book_.has_bid()) {
            px = std::max(px, book_.best_bid() + 1);
        }
        return std::clamp<int64_t>(px, kMinTick, kMaxTick);
    }

    int64_t pick_crossing_tick(Side side) noexcept {
        const int64_t offset = static_cast<int64_t>(rng_.next() % 4);
        int64_t px = mid_tick_;
        if (side == Side::Buy && book_.has_ask()) {
            px = book_.best_ask() + offset;
        } else if (side == Side::Sell && book_.has_bid()) {
            px = book_.best_bid() - offset;
        } else {
            return pick_non_crossing_tick(side);
        }
        return std::clamp<int64_t>(px, kMinTick + 1, kMaxTick - 1);
    }

    static uint32_t to_wire_price(int64_t tick) noexcept {
        return static_cast<uint32_t>(tick * static_cast<int64_t>(kTickDivisor));
    }

    OrderCommand emit_add(OrderCommand& cmd, bool force_cross = false) {
        const Side side = (rng_.next() & 1ULL) == 0 ? Side::Buy : Side::Sell;
        const bool cross = (mode_ == ConsistentMode::CrossingMatch) &&
                           (force_cross || (rng_.next() % 100) < 25);
        const int64_t tick = cross ? pick_crossing_tick(side) : pick_non_crossing_tick(side);
        const uint32_t qty = static_cast<uint32_t>((1 + (rng_.next() % 10)) * 100);
        const uint64_t id = next_order_ref_++;

        cmd.kind = MsgKind::Add;
        cmd.order_ref = id;
        cmd.side = side;
        cmd.shares = qty;
        cmd.stock = stock_;
        cmd.price = to_wire_price(tick);

        if (mode_ == ConsistentMode::CrossingMatch) {
            book_.add_with_match(id, side, tick, qty);
        } else {
            book_.add_resting(id, side, tick, qty);
        }
        ++generated_;
        return cmd;
    }

    OrderCommand emit_cancel(OrderCommand& cmd) {
        const uint64_t id = book_.random_live_id(rng_);
        RefOrder ord{};
        (void)book_.lookup(id, ord);

        if (mode_ == ConsistentMode::CrossingMatch) {
            // In order-entry matching mode the book itself executes fills, so send
            // full cancels (shares = 0) to avoid stale delta-qty drift on partial fills.
            cmd.kind = MsgKind::Cancel;
            cmd.order_ref = id;
            cmd.shares = 0;
            book_.reduce_or_remove(id, 0);
            ++generated_;
            return cmd;
        }

        const bool full = (rng_.next() % 2 == 0) || ord.qty <= 100;
        const uint32_t cx_qty = full ? ord.qty : static_cast<uint32_t>(100);

        cmd.kind = MsgKind::Cancel;
        cmd.order_ref = id;
        cmd.shares = cx_qty;

        book_.reduce_or_remove(id, cx_qty);
        ++generated_;
        return cmd;
    }

    OrderCommand emit_replace(OrderCommand& cmd) {
        const uint64_t orig_id = book_.random_live_id(rng_);
        RefOrder ord{};
        (void)book_.lookup(orig_id, ord);
        const uint64_t new_id = next_order_ref_++;
        const uint32_t new_qty = static_cast<uint32_t>((1 + (rng_.next() % 10)) * 100);

        // Remove original first so best bid/ask reflects post-cancel state before picking new price.
        book_.reduce_or_remove(orig_id, ord.qty);

        const bool cross = (mode_ == ConsistentMode::CrossingMatch) && ((rng_.next() % 100) < 20);
        const int64_t new_tick = cross ? pick_crossing_tick(ord.side) : pick_non_crossing_tick(ord.side);

        cmd.kind = MsgKind::Modify;
        cmd.order_ref = orig_id;
        cmd.new_order_ref = new_id;
        cmd.shares = new_qty;
        cmd.price = to_wire_price(new_tick);

        if (mode_ == ConsistentMode::CrossingMatch) {
            book_.add_with_match(new_id, ord.side, new_tick, new_qty);
        } else {
            book_.add_resting(new_id, ord.side, new_tick, new_qty);
        }
        ++generated_;
        return cmd;
    }

    OrderCommand emit_execute(OrderCommand& cmd) {
        Side side = (rng_.next() & 1ULL) == 0 ? Side::Buy : Side::Sell;
        if (side == Side::Buy && !book_.has_bid()) side = Side::Sell;
        if (side == Side::Sell && !book_.has_ask()) side = Side::Buy;

        const RefOrder ord = book_.front_order(side);
        const bool full = (rng_.next() % 2 == 0) || ord.qty <= 100;
        const uint32_t ex_qty = full ? ord.qty : static_cast<uint32_t>(100);

        cmd.kind = MsgKind::Execute;
        cmd.order_ref = ord.order_id;
        cmd.shares = ex_qty;
        cmd.match_number = next_match_num_++;

        book_.reduce_or_remove(ord.order_id, ex_qty);
        ++generated_;
        return cmd;
    }

    OrderCommand emit_trade_print(OrderCommand& cmd) {
        const Side side = (rng_.next() & 1ULL) == 0 ? Side::Buy : Side::Sell;
        cmd.kind = MsgKind::Trade;
        cmd.order_ref = next_order_ref_;  // Non-displayed / off-book trade print ref.
        cmd.side = side;
        cmd.shares = static_cast<uint32_t>((1 + (rng_.next() % 5)) * 100);
        cmd.stock = stock_;
        cmd.price = to_wire_price(mid_tick_);
        cmd.match_number = next_match_num_++;
        ++generated_;
        return cmd;
    }

    uint64_t total_messages_{0};
    uint64_t generated_{0};
    ConsistentMode mode_{ConsistentMode::ExchangeL3};
    uint64_t timestamp_ns_{1700000000000000000ULL};
    uint64_t next_order_ref_{1};
    uint64_t next_match_num_{1};
    int64_t mid_tick_{18500};
    SplitMix64 rng_;
    uint16_t locate_{1};
    std::array<char, kStockLen> stock_{};
    ReferenceBook book_;
};

}  // namespace feed::sim
