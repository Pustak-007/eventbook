// Order book on the bounded price domain (0, 1). Prices and sizes are integers in millionths.
//
// A probability has few possible prices, so each side is a plain array with one slot per tick plus a
// HierarchicalBitset of the occupied slots. No allocation and no search on update.
//
// The array needs a tick. A price that is not a multiple of it raises OffGrid before anything is
// changed: rounding it would silently merge two levels. The caller may then regrid() to a finer tick.
#pragma once

#include <cstddef>
#include <cstdint>
#include <optional>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

#include "eventbook/bitset.hpp"

namespace eventbook {

inline constexpr std::int64_t kMicro = 1'000'000;

using Level = std::pair<std::int64_t, std::int64_t>;  // price, size

struct OffGrid : std::invalid_argument {
    using std::invalid_argument::invalid_argument;
};

class Side {
   public:
    explicit Side(std::int64_t tick)
        : tick_(checked_tick(tick)),
          sizes_(static_cast<std::size_t>(kMicro / tick) + 1, 0),
          used_(sizes_.size()) {}

    // Returns whether the level was there before. Size zero removes it.
    bool set(std::int64_t price, std::int64_t size) {
        const std::size_t i = slot(price);
        if (size < 0) throw std::invalid_argument("negative size");
        const bool existed = sizes_[i] != 0;
        sizes_[i] = size;
        if (size != 0 && !existed) used_.insert(i);
        if (size == 0 && existed) used_.erase(i);
        return existed;
    }

    // Zero for a price with no level, which includes every price off the grid.
    [[nodiscard]] std::int64_t size_at(std::int64_t price) const {
        if (price <= 0 || price >= kMicro || price % tick_ != 0) return 0;
        return sizes_[static_cast<std::size_t>(price / tick_)];
    }

    [[nodiscard]] bool empty() const { return used_.empty(); }
    [[nodiscard]] std::optional<std::int64_t> lowest() const { return price_of(used_.min()); }
    [[nodiscard]] std::optional<std::int64_t> highest() const { return price_of(used_.max()); }

    template <typename Visit>
    void ascending(Visit visit) const {
        used_.ascending([&](std::size_t i) { visit(static_cast<std::int64_t>(i) * tick_, sizes_[i]); });
    }

    template <typename Visit>
    void descending(Visit visit) const {
        used_.descending([&](std::size_t i) { visit(static_cast<std::int64_t>(i) * tick_, sizes_[i]); });
    }

   private:
    static std::int64_t checked_tick(std::int64_t tick) {
        if (tick <= 0 || kMicro % tick != 0) throw std::invalid_argument("tick must divide 1");
        return tick;
    }

    [[nodiscard]] std::size_t slot(std::int64_t price) const {
        if (price <= 0 || price >= kMicro) throw std::invalid_argument("price outside (0, 1)");
        if (price % tick_ != 0) {
            throw OffGrid("price " + std::to_string(price) + " is not a multiple of tick " +
                          std::to_string(tick_));
        }
        return static_cast<std::size_t>(price / tick_);
    }

    [[nodiscard]] std::optional<std::int64_t> price_of(std::size_t i) const {
        if (i == HierarchicalBitset::npos) return std::nullopt;
        return static_cast<std::int64_t>(i) * tick_;
    }

    std::int64_t tick_;
    std::vector<std::int64_t> sizes_;
    HierarchicalBitset used_;
};

class Book {
   public:
    explicit Book(std::int64_t tick) : tick_(tick), bids_(tick), asks_(tick) {}

    // All or nothing: a bad level leaves the book as it was.
    void replace(const std::vector<Level>& bids, const std::vector<Level>& asks) {
        Side new_bids = filled(bids, tick_);
        Side new_asks = filled(asks, tick_);
        bids_ = std::move(new_bids);
        asks_ = std::move(new_asks);
    }

    bool set_level(bool bid, std::int64_t price, std::int64_t size) {
        return (bid ? bids_ : asks_).set(price, size);
    }

    // Same levels on another tick. Throws, changing nothing, if a level does not fit the new one.
    void regrid(std::int64_t tick) {
        Book other(tick);
        bids_.ascending([&](std::int64_t p, std::int64_t s) { other.bids_.set(p, s); });
        asks_.ascending([&](std::int64_t p, std::int64_t s) { other.asks_.set(p, s); });
        *this = std::move(other);
    }

    [[nodiscard]] std::int64_t tick() const { return tick_; }
    [[nodiscard]] const Side& bids() const { return bids_; }
    [[nodiscard]] const Side& asks() const { return asks_; }
    [[nodiscard]] std::optional<std::int64_t> best_bid() const { return bids_.highest(); }
    [[nodiscard]] std::optional<std::int64_t> best_ask() const { return asks_.lowest(); }

    [[nodiscard]] bool is_crossed() const {
        const auto bid = best_bid(), ask = best_ask();
        return bid && ask && *bid >= *ask;
    }

   private:
    static Side filled(const std::vector<Level>& levels, std::int64_t tick) {
        Side side(tick);
        for (const auto& [price, size] : levels) {
            if (size == 0) throw std::invalid_argument("snapshot level with zero size");
            if (side.set(price, size)) throw std::invalid_argument("a price appears twice");
        }
        return side;
    }

    std::int64_t tick_;
    Side bids_, asks_;
};

}  // namespace eventbook
