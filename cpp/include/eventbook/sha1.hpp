// SHA-1 (FIPS 180-4), because the venue uses it as a checksum. Not for security.
//
// A hasher can be copied midway, so many endings of one long text cost one pass over the text.
#pragma once

#include <array>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <string>
#include <string_view>

namespace eventbook {

class Sha1 {
   public:
    void update(std::string_view text) {
        const auto* data = reinterpret_cast<const unsigned char*>(text.data());
        std::size_t left = text.size();
        const std::size_t used = total_ % 64;
        total_ += left;
        if (used != 0) {
            const std::size_t take = left < 64 - used ? left : 64 - used;
            if (take != 0) std::memcpy(buffer_.data() + used, data, take);
            if (used + take < 64) return;
            compress(buffer_.data());
            data += take;
            left -= take;
        }
        for (; left >= 64; data += 64, left -= 64) compress(data);
        if (left != 0) std::memcpy(buffer_.data(), data, left);
    }

    // Lower-case hex digest. The hasher is used up afterwards.
    std::string finish() {
        const std::uint64_t bits = total_ * 8;
        std::size_t used = total_ % 64;
        buffer_[used++] = 0x80;
        if (used > 56) {
            std::memset(buffer_.data() + used, 0, 64 - used);
            compress(buffer_.data());
            used = 0;
        }
        std::memset(buffer_.data() + used, 0, 56 - used);
        for (std::size_t i = 0; i < 8; ++i) {
            buffer_[56 + i] = static_cast<unsigned char>(bits >> (56 - 8 * i));
        }
        compress(buffer_.data());
        std::string hex(40, '0');
        for (std::size_t i = 0; i < 40; ++i) {
            hex[i] = "0123456789abcdef"[state_[i / 8] >> (28 - 4 * (i % 8)) & 0xF];
        }
        return hex;
    }

   private:
    void compress(const unsigned char* block) {
        std::array<std::uint32_t, 16> w;
        for (std::size_t i = 0; i < 16; ++i) {
            w[i] = std::uint32_t{block[4 * i]} << 24 | std::uint32_t{block[4 * i + 1]} << 16 |
                   std::uint32_t{block[4 * i + 2]} << 8 | std::uint32_t{block[4 * i + 3]};
        }
        auto [a, b, c, d, e] = state_;
        const auto round = [&](std::size_t i, std::uint32_t f, std::uint32_t k) {
            if (i >= 16) {
                w[i % 16] = std::rotl(
                    w[(i + 13) % 16] ^ w[(i + 8) % 16] ^ w[(i + 2) % 16] ^ w[i % 16], 1);
            }
            const std::uint32_t next = std::rotl(a, 5) + f + e + k + w[i % 16];
            e = d;
            d = c;
            c = std::rotl(b, 30);
            b = a;
            a = next;
        };
        std::size_t i = 0;
        for (; i < 20; ++i) round(i, (b & c) | (~b & d), 0x5A827999);
        for (; i < 40; ++i) round(i, b ^ c ^ d, 0x6ED9EBA1);
        for (; i < 60; ++i) round(i, (b & c) | (b & d) | (c & d), 0x8F1BBCDC);
        for (; i < 80; ++i) round(i, b ^ c ^ d, 0xCA62C1D6);
        state_[0] += a;
        state_[1] += b;
        state_[2] += c;
        state_[3] += d;
        state_[4] += e;
    }

    std::array<std::uint32_t, 5> state_{0x67452301, 0xEFCDAB89, 0x98BADCFE, 0x10325476, 0xC3D2E1F0};
    std::array<unsigned char, 64> buffer_{};
    std::uint64_t total_ = 0;
};

}  // namespace eventbook
