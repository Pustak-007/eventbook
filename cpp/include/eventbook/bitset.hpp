// A set of small integers that finds its smallest and largest member in a few instructions.
//
// Layer 0 has one bit per member. Each higher layer has one bit per 64-bit word of the layer below,
// set when that word is not zero, up to a top layer of a single word. Finding the minimum or maximum
// walks down one word per layer: two for 1,001 prices, four for a million.
#pragma once

#include <bit>
#include <cstddef>
#include <cstdint>
#include <vector>

namespace eventbook {

class HierarchicalBitset {
   public:
    static constexpr std::size_t npos = static_cast<std::size_t>(-1);

    explicit HierarchicalBitset(std::size_t capacity) {
        std::size_t words = capacity;
        do {
            words = (words + 63) / 64;
            layers_.emplace_back(words, 0);
        } while (words > 1);
    }

    void insert(std::size_t i) {
        for (auto& layer : layers_) {
            const std::uint64_t before = layer[i / 64];
            layer[i / 64] = before | bit(i);
            if (before != 0) return;  // the layers above already know this word is in use
            i /= 64;
        }
    }

    void erase(std::size_t i) {
        for (auto& layer : layers_) {
            if ((layer[i / 64] &= ~bit(i)) != 0) return;
            i /= 64;
        }
    }

    [[nodiscard]] bool empty() const { return layers_.back()[0] == 0; }

    [[nodiscard]] std::size_t min() const {
        if (empty()) return npos;
        std::size_t i = 0;
        for (auto layer = layers_.rbegin(); layer != layers_.rend(); ++layer) {
            i = i * 64 + static_cast<std::size_t>(std::countr_zero((*layer)[i]));
        }
        return i;
    }

    [[nodiscard]] std::size_t max() const {
        if (empty()) return npos;
        std::size_t i = 0;
        for (auto layer = layers_.rbegin(); layer != layers_.rend(); ++layer) {
            i = i * 64 + 63 - static_cast<std::size_t>(std::countl_zero((*layer)[i]));
        }
        return i;
    }

    // Calls visit(i) for every member. The set must not change meanwhile.
    template <typename Visit>
    void ascending(Visit visit) const {
        const auto& words = layers_.front();
        for (std::size_t w = 0; w < words.size(); ++w) {
            for (std::uint64_t rest = words[w]; rest != 0; rest &= rest - 1) {
                visit(w * 64 + static_cast<std::size_t>(std::countr_zero(rest)));
            }
        }
    }

    template <typename Visit>
    void descending(Visit visit) const {
        const auto& words = layers_.front();
        for (std::size_t w = words.size(); w-- > 0;) {
            for (std::uint64_t rest = words[w]; rest != 0;) {
                const auto top = 63 - static_cast<std::size_t>(std::countl_zero(rest));
                visit(w * 64 + top);
                rest ^= bit(top);
            }
        }
    }

   private:
    static constexpr std::uint64_t bit(std::size_t i) { return std::uint64_t{1} << (i % 64); }

    std::vector<std::vector<std::uint64_t>> layers_;
};

}  // namespace eventbook
