// Random operations on Book against std::map, built with the address and undefined-behaviour
// sanitizers. The Python tests check values through the bindings; this one looks for memory errors.
#include <cstdio>
#include <cstdlib>
#include <iterator>
#include <map>
#include <random>
#include <string>

#include "eventbook/book.hpp"
#include "eventbook/render.hpp"

using eventbook::Book;
using eventbook::Level;

#define CHECK(condition)                                               \
    do {                                                               \
        if (!(condition)) {                                            \
            std::printf("line %d, tick %lld, step %d: %s\n", __LINE__, \
                        static_cast<long long>(tick), step, #condition); \
            std::exit(1);                                              \
        }                                                              \
    } while (false)

int main() {
    for (const std::int64_t tick : {100'000, 15'625, 10'000, 1'000, 100, 1}) {
        std::mt19937_64 random(static_cast<std::uint64_t>(tick));
        Book book(tick);
        std::map<std::int64_t, std::int64_t> bids, asks;
        const std::int64_t last = 1'000'000 / tick - 1;
        for (int step = 0; step < 200'000; ++step) {
            const bool bid = random() % 2 != 0;
            auto& side = bid ? bids : asks;
            // Often a price near an end or an existing one, where bit tricks go wrong.
            std::int64_t k = 1 + static_cast<std::int64_t>(random() % static_cast<std::uint64_t>(last));
            if (random() % 8 == 0) k = random() % 2 != 0 ? 1 : last;
            if (!side.empty() && random() % 2 != 0) {
                k = (random() % 2 != 0 ? side.begin()->first : std::prev(side.end())->first) / tick;
            }
            const std::int64_t size = random() % 2 != 0 ? 0 : 1 + static_cast<std::int64_t>(random() % 1000);
            CHECK(book.set_level(bid, k * tick, size) == (side.count(k * tick) != 0));
            if (size != 0) side[k * tick] = size; else side.erase(k * tick);
            CHECK(book.best_bid() == (bids.empty() ? std::nullopt : std::optional(bids.rbegin()->first)));
            CHECK(book.best_ask() == (asks.empty() ? std::nullopt : std::optional(asks.begin()->first)));
            if (step % 5'000 == 0) {
                std::vector<Level> up, down;
                book.bids().ascending([&](auto p, auto s) { up.emplace_back(p, s); });
                book.asks().descending([&](auto p, auto s) { down.emplace_back(p, s); });
                CHECK(up == std::vector<Level>(bids.begin(), bids.end()));
                CHECK(down == std::vector<Level>(asks.rbegin(), asks.rend()));
                std::string text;
                eventbook::append_levels(text, book.bids(), false);
                CHECK(text.size() >= 2 && text.back() == ']');
            }
        }
    }
    std::puts("ok");
}
