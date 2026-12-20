#pragma once

#include <cstddef>
#include <cstdint>

#include "feed/myalloc_memory.hpp"
#include "feed/order_command.hpp"
#include "lob/order_map.hpp"
#include "lob/types.hpp"

namespace feed::integration {

struct AdapterStats {
    uint64_t itch_total{0};
    uint64_t itch_filtered_out{0};
    uint64_t system_events{0};
    uint64_t trade_prints{0};
    uint64_t adds_emitted{0};
    uint64_t cancels_emitted{0};
    uint64_t modifies_emitted{0};
    uint64_t replaces_emitted{0};
    uint64_t executes_emitted{0};
    uint64_t untracked_refs{0};
    uint64_t table_full{0};
    uint64_t duplicate_refs{0};
};

// Zero-allocation (post-init) adapter translating ITCH-style feed::OrderCommand (64 B)
// into limit-order-book-engine lob::OrderCommand (40 B, with timestamp/trader_id/STP)
// for FlatTickOrderBook.
//
// Uses lob::SwissOrderMap (SSE2 16-wide SIMD open-addressing) + a myalloc-backed
// OrderState pool and intrusive index free list, so:
//   - Arbitrary sparse 64-bit exchange order_refs work in O(1) (no dense-ID limit).
//   - Pool size tracks peak *live* orders rather than lifetime message count.
//   - ITCH 'U' (Replace) preserves side, and partial 'X'/'E' preserve FIFO priority.
class ItchToLobAdapter {
public:
    explicit ItchToLobAdapter(std::size_t max_live_orders = 131072,
                              uint16_t target_stock_locate = 0,
                              uint32_t price_divisor = 100,
                              lob::Price price_base_offset = 0)
        : map_(max_live_orders),
          states_(max_live_orders),
          free_stack_(max_live_orders),
          target_locate_(target_stock_locate),
          price_divisor_(price_divisor == 0 ? 1 : price_divisor),
          price_base_offset_(price_base_offset) {
        reset();
    }

    void reset() noexcept {
        map_.clear();
        states_.zero();
        const std::size_t cap = free_stack_.size();
        for (std::size_t i = 0; i < cap; ++i) {
            free_stack_[i] = static_cast<uint32_t>(cap - 1 - i);
        }
        free_top_ = cap;
        stats_ = AdapterStats{};
    }

    [[nodiscard]] std::size_t active_refs() const noexcept { return map_.size(); }
    [[nodiscard]] std::size_t map_memory_bytes() const noexcept { return map_.memory_bytes(); }

    // Translates one ordered ITCH command and invokes emit(const lob::OrderCommand&)
    // 0, 1, or 2 times (2 times for ITCH 'U' Replace with a new order_ref).
    template <typename EmitFn>
    void translate(const feed::OrderCommand& cmd, EmitFn&& emit) noexcept {
        ++stats_.itch_total;

        if (cmd.kind == MsgKind::SystemEvent) {
            ++stats_.system_events;
            return;
        }
        if (target_locate_ != 0 && cmd.stock_locate != target_locate_) {
            ++stats_.itch_filtered_out;
            return;
        }

        switch (cmd.kind) {
            case MsgKind::SystemEvent:
                return;

            case MsgKind::Trade:
                // Non-cross trade print: informational, does not rest/remove book liquidity.
                ++stats_.trade_prints;
                return;

            case MsgKind::Add: {
                if (cmd.order_ref == 0) {
                    ++stats_.untracked_refs;
                    return;
                }
                const lob::Side side = to_lob_side(cmd.side);
                const lob::Price px = to_ticks(cmd.price);
                if (!insert_state(cmd.order_ref, px, cmd.shares, side)) {
                    return;
                }
                ++stats_.adds_emitted;
                emit(make_lob_cmd(cmd.order_ref, px, cmd.timestamp_ns, cmd.shares,
                                  lob::CmdType::Add, side));
                return;
            }

            case MsgKind::Cancel: {
                const uint32_t slot = map_.find(cmd.order_ref);
                if (slot == lob::kNullIdx) {
                    ++stats_.untracked_refs;
                    return;
                }
                OrderState& st = states_[slot];
                const lob::Side side = static_cast<lob::Side>(st.side);
                const lob::Price old_px = st.price_ticks;
                if (cmd.shares == 0 || cmd.shares >= st.qty) {
                    const uint32_t old_qty = st.qty;
                    erase_state(cmd.order_ref, slot);
                    ++stats_.cancels_emitted;
                    emit(make_lob_cmd(cmd.order_ref, old_px, cmd.timestamp_ns, old_qty,
                                      lob::CmdType::Cancel, side));
                } else {
                    st.qty -= cmd.shares;
                    ++stats_.modifies_emitted;
                    emit(make_lob_cmd(cmd.order_ref, old_px, cmd.timestamp_ns, st.qty,
                                      lob::CmdType::Modify, side));
                }
                return;
            }

            case MsgKind::Modify: {
                const uint32_t slot = map_.find(cmd.order_ref);
                if (slot == lob::kNullIdx) {
                    ++stats_.untracked_refs;
                    return;
                }
                OrderState& orig = states_[slot];
                const lob::Side side = static_cast<lob::Side>(orig.side);
                const lob::Price new_px = to_ticks(cmd.price);

                if (cmd.new_order_ref == 0 || cmd.new_order_ref == cmd.order_ref) {
                    if (cmd.shares == 0) {
                        const lob::Price old_px = orig.price_ticks;
                        erase_state(cmd.order_ref, slot);
                        ++stats_.modifies_emitted;
                        emit(make_lob_cmd(cmd.order_ref, old_px, cmd.timestamp_ns, 0,
                                          lob::CmdType::Modify, side));
                    } else {
                        orig.price_ticks = new_px;
                        orig.qty = cmd.shares;
                        ++stats_.modifies_emitted;
                        emit(make_lob_cmd(cmd.order_ref, new_px, cmd.timestamp_ns, cmd.shares,
                                          lob::CmdType::Modify, side));
                    }
                    return;
                }

                // Standard ITCH 'U' replace: cancel original ref, add new ref preserving side.
                const lob::Price old_px = orig.price_ticks;
                const uint32_t old_qty = orig.qty;
                erase_state(cmd.order_ref, slot);
                ++stats_.replaces_emitted;
                emit(make_lob_cmd(cmd.order_ref, old_px, cmd.timestamp_ns, old_qty,
                                  lob::CmdType::Cancel, side));

                if (cmd.shares > 0 && insert_state(cmd.new_order_ref, new_px, cmd.shares, side)) {
                    emit(make_lob_cmd(cmd.new_order_ref, new_px, cmd.timestamp_ns, cmd.shares,
                                      lob::CmdType::Add, side));
                }
                return;
            }

            case MsgKind::Execute: {
                const uint32_t slot = map_.find(cmd.order_ref);
                if (slot == lob::kNullIdx) {
                    ++stats_.untracked_refs;
                    return;
                }
                OrderState& st = states_[slot];
                const lob::Side side = static_cast<lob::Side>(st.side);
                const lob::Price old_px = st.price_ticks;
                ++stats_.executes_emitted;
                if (cmd.shares == 0 || cmd.shares >= st.qty) {
                    const uint32_t old_qty = st.qty;
                    erase_state(cmd.order_ref, slot);
                    emit(make_lob_cmd(cmd.order_ref, old_px, cmd.timestamp_ns, old_qty,
                                      lob::CmdType::Cancel, side));
                } else {
                    st.qty -= cmd.shares;
                    emit(make_lob_cmd(cmd.order_ref, old_px, cmd.timestamp_ns, st.qty,
                                      lob::CmdType::Modify, side));
                }
                return;
            }
        }
    }

    [[nodiscard]] const AdapterStats& stats() const noexcept { return stats_; }

private:
    struct OrderState {
        lob::Price price_ticks{0};
        uint32_t qty{0};
        uint8_t side{0};
        uint8_t pad[3]{};
    };
    static_assert(sizeof(OrderState) == 16);

    [[nodiscard]] bool insert_state(uint64_t ref,
                                    lob::Price px,
                                    uint32_t qty,
                                    lob::Side side) noexcept {
        if (free_top_ == 0) {
            ++stats_.table_full;
            return false;
        }
        const uint32_t slot = free_stack_[free_top_ - 1];
        if (!map_.insert(ref, slot)) {
            if (map_.find(ref) != lob::kNullIdx) {
                ++stats_.duplicate_refs;
            } else {
                ++stats_.table_full;
            }
            return false;
        }
        --free_top_;
        states_[slot] = OrderState{px, qty, static_cast<uint8_t>(side), {}};
        return true;
    }

    void erase_state(uint64_t ref, uint32_t slot) noexcept {
        (void)map_.erase(ref);
        free_stack_[free_top_++] = slot;
    }

    [[nodiscard]] static lob::OrderCommand make_lob_cmd(uint64_t order_id,
                                                        lob::Price price,
                                                        uint64_t timestamp,
                                                        uint32_t qty,
                                                        lob::CmdType cmd_type,
                                                        lob::Side side) noexcept {
        lob::OrderCommand out{};
        out.order_id = order_id;
        out.price = price;
        out.timestamp = timestamp;
        out.qty = qty;
        out.trader_id = 0;
        out.cmd_type = cmd_type;
        out.side = side;
        out.order_type = lob::OrderType::Limit;
        out.tif = lob::TimeInForce::GTC;
        out.stp = lob::StpPolicy::None;
        return out;
    }

    [[nodiscard]] static lob::Side to_lob_side(feed::Side s) noexcept {
        return (s == feed::Side::Buy) ? lob::Side::Buy : lob::Side::Sell;
    }

    [[nodiscard]] lob::Price to_ticks(uint32_t wire_price) const noexcept {
        return static_cast<lob::Price>(wire_price / price_divisor_) - price_base_offset_;
    }

    lob::SwissOrderMap map_;
    mem::MyAllocBuffer<OrderState> states_;
    mem::MyAllocBuffer<uint32_t> free_stack_;
    std::size_t free_top_{0};
    uint16_t target_locate_{0};
    uint32_t price_divisor_{100};
    lob::Price price_base_offset_{0};
    AdapterStats stats_{};
};

}  // namespace feed::integration
