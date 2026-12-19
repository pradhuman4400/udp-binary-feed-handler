#pragma once

#include <cstddef>
#include <cstdint>

#include "feed/myalloc_memory.hpp"
#include "feed/order_command.hpp"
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
    uint64_t ref_out_of_range{0};
};

// Zero-allocation (post-init) adapter translating ITCH-style feed::OrderCommand (64 B)
// into limit-order-book-engine lob::OrderCommand (32 B) for FlatTickOrderBook.
//
// Why keep a small order-state table (allocated via myalloc)?
//   - ITCH 'U' (Replace) carries orig_order_ref + new_order_ref without repeating side.
//   - ITCH 'X' (Cancel) and 'E' (Execute) reduce shares incrementally, whereas
//     FlatTickOrderBook::cancel_order() is a full cancel and modify_order() sets qty.
// Tracking {price_ticks, qty, side, alive} per order_ref lets every message translate
// cleanly with O(1) array indexing and zero heap allocation on the hot path.
class ItchToLobAdapter {
public:
    explicit ItchToLobAdapter(std::size_t max_order_ref = 131072,
                              uint16_t target_stock_locate = 0,
                              uint32_t price_divisor = 100,
                              lob::Price price_base_offset = 0)
        : state_(max_order_ref + 1),
          target_locate_(target_stock_locate),
          price_divisor_(price_divisor == 0 ? 1 : price_divisor),
          price_base_offset_(price_base_offset) {}

    void reset() noexcept {
        state_.zero();
        stats_ = AdapterStats{};
    }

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
                if (cmd.order_ref == 0 || cmd.order_ref >= state_.size()) {
                    ++stats_.ref_out_of_range;
                    return;
                }
                const lob::Side side = to_lob_side(cmd.side);
                const lob::Price px = to_ticks(cmd.price);
                state_[static_cast<std::size_t>(cmd.order_ref)] = OrderState{
                    px, cmd.shares, static_cast<uint8_t>(side), 1u, {}};
                ++stats_.adds_emitted;
                emit(lob::OrderCommand{
                    cmd.order_ref, px, cmd.shares,
                    lob::CmdType::Add, side,
                    lob::OrderType::Limit, lob::TimeInForce::GTC,
                    cmd.timestamp_ns});
                return;
            }

            case MsgKind::Cancel: {
                if (cmd.order_ref == 0 || cmd.order_ref >= state_.size()) {
                    ++stats_.ref_out_of_range;
                    return;
                }
                OrderState& st = state_[static_cast<std::size_t>(cmd.order_ref)];
                if (!st.alive) {
                    ++stats_.untracked_refs;
                    return;
                }
                const lob::Side side = static_cast<lob::Side>(st.side);
                if (cmd.shares == 0 || cmd.shares >= st.qty) {
                    const uint32_t old_qty = st.qty;
                    st.alive = 0;
                    st.qty = 0;
                    ++stats_.cancels_emitted;
                    emit(lob::OrderCommand{
                        cmd.order_ref, st.price_ticks, old_qty,
                        lob::CmdType::Cancel, side,
                        lob::OrderType::Limit, lob::TimeInForce::GTC,
                        cmd.timestamp_ns});
                } else {
                    st.qty -= cmd.shares;
                    ++stats_.modifies_emitted;
                    emit(lob::OrderCommand{
                        cmd.order_ref, st.price_ticks, st.qty,
                        lob::CmdType::Modify, side,
                        lob::OrderType::Limit, lob::TimeInForce::GTC,
                        cmd.timestamp_ns});
                }
                return;
            }

            case MsgKind::Modify: {
                if (cmd.order_ref == 0 || cmd.order_ref >= state_.size()) {
                    ++stats_.ref_out_of_range;
                    return;
                }
                OrderState& orig = state_[static_cast<std::size_t>(cmd.order_ref)];
                if (!orig.alive) {
                    ++stats_.untracked_refs;
                    return;
                }
                const lob::Side side = static_cast<lob::Side>(orig.side);
                const lob::Price new_px = to_ticks(cmd.price);

                if (cmd.new_order_ref == 0 || cmd.new_order_ref == cmd.order_ref) {
                    orig.price_ticks = new_px;
                    orig.qty = cmd.shares;
                    if (cmd.shares == 0) {
                        orig.alive = 0;
                    }
                    ++stats_.modifies_emitted;
                    emit(lob::OrderCommand{
                        cmd.order_ref, new_px, cmd.shares,
                        lob::CmdType::Modify, side,
                        lob::OrderType::Limit, lob::TimeInForce::GTC,
                        cmd.timestamp_ns});
                    return;
                }

                if (cmd.new_order_ref >= state_.size()) {
                    ++stats_.ref_out_of_range;
                    return;
                }

                // Standard ITCH 'U' replace: cancel original ref, add new ref preserving side.
                const lob::Price old_px = orig.price_ticks;
                const uint32_t old_qty = orig.qty;
                orig.alive = 0;
                orig.qty = 0;
                ++stats_.replaces_emitted;
                emit(lob::OrderCommand{
                    cmd.order_ref, old_px, old_qty,
                    lob::CmdType::Cancel, side,
                    lob::OrderType::Limit, lob::TimeInForce::GTC,
                    cmd.timestamp_ns});

                if (cmd.shares > 0) {
                    state_[static_cast<std::size_t>(cmd.new_order_ref)] = OrderState{
                        new_px, cmd.shares, static_cast<uint8_t>(side), 1u, {}};
                    emit(lob::OrderCommand{
                        cmd.new_order_ref, new_px, cmd.shares,
                        lob::CmdType::Add, side,
                        lob::OrderType::Limit, lob::TimeInForce::GTC,
                        cmd.timestamp_ns});
                }
                return;
            }

            case MsgKind::Execute: {
                if (cmd.order_ref == 0 || cmd.order_ref >= state_.size()) {
                    ++stats_.ref_out_of_range;
                    return;
                }
                OrderState& st = state_[static_cast<std::size_t>(cmd.order_ref)];
                if (!st.alive) {
                    ++stats_.untracked_refs;
                    return;
                }
                const lob::Side side = static_cast<lob::Side>(st.side);
                ++stats_.executes_emitted;
                if (cmd.shares == 0 || cmd.shares >= st.qty) {
                    const uint32_t old_qty = st.qty;
                    st.alive = 0;
                    st.qty = 0;
                    emit(lob::OrderCommand{
                        cmd.order_ref, st.price_ticks, old_qty,
                        lob::CmdType::Cancel, side,
                        lob::OrderType::Limit, lob::TimeInForce::GTC,
                        cmd.timestamp_ns});
                } else {
                    st.qty -= cmd.shares;
                    emit(lob::OrderCommand{
                        cmd.order_ref, st.price_ticks, st.qty,
                        lob::CmdType::Modify, side,
                        lob::OrderType::Limit, lob::TimeInForce::GTC,
                        cmd.timestamp_ns});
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
        uint8_t alive{0};
        uint8_t pad[2]{};
    };
    static_assert(sizeof(OrderState) == 16);

    [[nodiscard]] static lob::Side to_lob_side(feed::Side s) noexcept {
        return (s == feed::Side::Buy) ? lob::Side::Buy : lob::Side::Sell;
    }

    [[nodiscard]] lob::Price to_ticks(uint32_t wire_price) const noexcept {
        return static_cast<lob::Price>(wire_price / price_divisor_) - price_base_offset_;
    }

    mem::MyAllocBuffer<OrderState> state_;
    uint16_t target_locate_{0};
    uint32_t price_divisor_{100};
    lob::Price price_base_offset_{0};
    AdapterStats stats_{};
};

}  // namespace feed::integration
