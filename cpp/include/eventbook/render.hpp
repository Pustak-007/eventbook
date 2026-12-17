// The levels of a book as the venue writes them in JSON, for its checksum. See venuehash.py, which
// knows the rest of the document and is the reference for this code.
#pragma once

#include <cstdint>
#include <string>

#include "eventbook/book.hpp"

namespace eventbook {

// Shortest decimal text of a non-negative number of millionths: 100000 -> 0.1
inline void append_decimal(std::string& out, std::int64_t micro) {
    char digits[32];
    char* const end = digits + sizeof digits;
    char* start = end;
    auto whole = static_cast<std::uint64_t>(micro / kMicro);
    auto fraction = static_cast<std::uint32_t>(micro % kMicro);
    if (fraction != 0) {
        int places = 6;
        for (; fraction % 10 == 0; fraction /= 10) --places;
        for (; places > 0; --places, fraction /= 10) *--start = static_cast<char>('0' + fraction % 10);
        *--start = '.';
    }
    do {
        *--start = static_cast<char>('0' + whole % 10);
        whole /= 10;
    } while (whole != 0);
    out.append(start, end);
}

// [{"price":"0.1","size":"5"},...] with bids from low to high and asks from high to low.
inline void append_levels(std::string& out, const Side& side, bool descending) {
    out += '[';
    const auto add = [&](std::int64_t price, std::int64_t size) {
        if (out.back() != '[') out += ',';
        out += R"({"price":")";
        append_decimal(out, price);
        out += R"(","size":")";
        append_decimal(out, size);
        out += R"("})";
    };
    descending ? side.descending(add) : side.ascending(add);
    out += ']';
}

}  // namespace eventbook
