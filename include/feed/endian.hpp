#pragma once

#include <bit>
#include <cstddef>
#include <cstdint>
#include <cstring>

#if defined(_MSC_VER)
#include <cstdlib>
#endif

namespace feed::endian {

static_assert(std::endian::native == std::endian::little ||
                  std::endian::native == std::endian::big,
              "Mixed-endian platforms are not supported.");

[[nodiscard]] constexpr uint16_t bswap16(uint16_t v) noexcept {
#if defined(__cpp_lib_byteswap) && __cpp_lib_byteswap >= 202110L
    return std::byteswap(v);
#elif defined(__GNUC__) || defined(__clang__)
    return __builtin_bswap16(v);
#elif defined(_MSC_VER)
    return _byteswap_ushort(v);
#else
    return static_cast<uint16_t>((v >> 8) | (v << 8));
#endif
}

[[nodiscard]] constexpr uint32_t bswap32(uint32_t v) noexcept {
#if defined(__cpp_lib_byteswap) && __cpp_lib_byteswap >= 202110L
    return std::byteswap(v);
#elif defined(__GNUC__) || defined(__clang__)
    return __builtin_bswap32(v);
#elif defined(_MSC_VER)
    return _byteswap_ulong(v);
#else
    return ((v & 0xFF000000u) >> 24) | ((v & 0x00FF0000u) >> 8) |
           ((v & 0x0000FF00u) << 8) | ((v & 0x000000FFu) << 24);
#endif
}

[[nodiscard]] constexpr uint64_t bswap64(uint64_t v) noexcept {
#if defined(__cpp_lib_byteswap) && __cpp_lib_byteswap >= 202110L
    return std::byteswap(v);
#elif defined(__GNUC__) || defined(__clang__)
    return __builtin_bswap64(v);
#elif defined(_MSC_VER)
    return _byteswap_uint64(v);
#else
    return ((v & 0xFF00000000000000ULL) >> 56) |
           ((v & 0x00FF000000000000ULL) >> 40) |
           ((v & 0x0000FF0000000000ULL) >> 24) |
           ((v & 0x000000FF00000000ULL) >> 8) |
           ((v & 0x00000000FF000000ULL) << 8) |
           ((v & 0x0000000000FF0000ULL) << 24) |
           ((v & 0x000000000000FF00ULL) << 40) |
           ((v & 0x00000000000000FFULL) << 56);
#endif
}

[[nodiscard]] constexpr uint16_t from_be16(uint16_t v) noexcept {
    if constexpr (std::endian::native == std::endian::little) {
        return bswap16(v);
    }
    return v;
}

[[nodiscard]] constexpr uint32_t from_be32(uint32_t v) noexcept {
    if constexpr (std::endian::native == std::endian::little) {
        return bswap32(v);
    }
    return v;
}

[[nodiscard]] constexpr uint64_t from_be64(uint64_t v) noexcept {
    if constexpr (std::endian::native == std::endian::little) {
        return bswap64(v);
    }
    return v;
}

[[nodiscard]] constexpr uint16_t to_be16(uint16_t v) noexcept {
    return from_be16(v);
}

[[nodiscard]] constexpr uint32_t to_be32(uint32_t v) noexcept {
    return from_be32(v);
}

[[nodiscard]] constexpr uint64_t to_be64(uint64_t v) noexcept {
    return from_be64(v);
}

// Alignment-safe, strict-aliasing-safe wire readers using std::memcpy.
// Under -O3 on x86-64 GCC/Clang these compile to mov + bswap (or movbe).
[[nodiscard]] inline uint8_t load_u8(const std::byte* p) noexcept {
    return std::to_integer<uint8_t>(*p);
}

[[nodiscard]] inline uint16_t load_be16(const std::byte* p) noexcept {
    uint16_t raw{};
    std::memcpy(&raw, p, sizeof(raw));
    return from_be16(raw);
}

[[nodiscard]] inline uint32_t load_be32(const std::byte* p) noexcept {
    uint32_t raw{};
    std::memcpy(&raw, p, sizeof(raw));
    return from_be32(raw);
}

[[nodiscard]] inline uint64_t load_be48(const std::byte* p) noexcept {
    return (static_cast<uint64_t>(load_u8(p + 0)) << 40) |
           (static_cast<uint64_t>(load_u8(p + 1)) << 32) |
           (static_cast<uint64_t>(load_u8(p + 2)) << 24) |
           (static_cast<uint64_t>(load_u8(p + 3)) << 16) |
           (static_cast<uint64_t>(load_u8(p + 4)) << 8) |
           static_cast<uint64_t>(load_u8(p + 5));
}

[[nodiscard]] inline uint64_t load_be64(const std::byte* p) noexcept {
    uint64_t raw{};
    std::memcpy(&raw, p, sizeof(raw));
    return from_be64(raw);
}

inline void store_u8(std::byte* p, uint8_t v) noexcept {
    *p = static_cast<std::byte>(v);
}

inline void store_be16(std::byte* p, uint16_t v) noexcept {
    const uint16_t be = to_be16(v);
    std::memcpy(p, &be, sizeof(be));
}

inline void store_be32(std::byte* p, uint32_t v) noexcept {
    const uint32_t be = to_be32(v);
    std::memcpy(p, &be, sizeof(be));
}

inline void store_be48(std::byte* p, uint64_t v) noexcept {
    store_u8(p + 0, static_cast<uint8_t>((v >> 40) & 0xFFu));
    store_u8(p + 1, static_cast<uint8_t>((v >> 32) & 0xFFu));
    store_u8(p + 2, static_cast<uint8_t>((v >> 24) & 0xFFu));
    store_u8(p + 3, static_cast<uint8_t>((v >> 16) & 0xFFu));
    store_u8(p + 4, static_cast<uint8_t>((v >> 8) & 0xFFu));
    store_u8(p + 5, static_cast<uint8_t>(v & 0xFFu));
}

inline void store_be64(std::byte* p, uint64_t v) noexcept {
    const uint64_t be = to_be64(v);
    std::memcpy(p, &be, sizeof(be));
}

}  // namespace feed::endian
