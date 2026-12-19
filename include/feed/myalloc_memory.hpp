#pragma once

#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <memory>
#include <new>
#include <type_traits>
#include <utility>

#include "myalloc.h"

namespace feed::mem {

// RAII deleter freeing storage allocated by my_malloc / my_aligned_alloc.
template <typename T>
struct MyAllocDeleter {
    void operator()(T* ptr) const noexcept {
        if (ptr != nullptr) {
            if constexpr (!std::is_trivially_destructible_v<T>) {
                std::destroy_at(ptr);
            }
            my_free(ptr);
        }
    }
};

template <typename T>
using MyAllocUniquePtr = std::unique_ptr<T, MyAllocDeleter<T>>;

// Allocates cache-line-aligned storage through custom-memory-allocator (myalloc)
// and constructs T in place.
template <typename T, std::size_t Alignment = 64, typename... Args>
[[nodiscard]] MyAllocUniquePtr<T> make_myalloc_unique(Args&&... args) {
    constexpr std::size_t kAlign = (Alignment >= alignof(T)) ? Alignment : alignof(T);
    static_assert((kAlign & (kAlign - 1)) == 0, "Alignment must be a power of two");
    // my_aligned_alloc follows C11 alignment rules: size must be a multiple of alignment.
    constexpr std::size_t kAllocSize = ((sizeof(T) + kAlign - 1) / kAlign) * kAlign;
    void* raw = my_aligned_alloc(kAlign, kAllocSize);
    if (raw == nullptr) {
        throw std::bad_alloc{};
    }
    try {
        T* obj = ::new (raw) T(std::forward<Args>(args)...);
        return MyAllocUniquePtr<T>(obj);
    } catch (...) {
        my_free(raw);
        throw;
    }
}

// Contiguous cache-line-aligned buffer backed by myalloc (for startup tables/arenas).
template <typename T>
class MyAllocBuffer {
    static_assert(std::is_trivially_copyable_v<T>, "MyAllocBuffer requires trivially copyable T");

public:
    MyAllocBuffer() noexcept = default;

    explicit MyAllocBuffer(std::size_t count) { reset(count); }

    ~MyAllocBuffer() noexcept { release(); }

    MyAllocBuffer(const MyAllocBuffer&) = delete;
    MyAllocBuffer& operator=(const MyAllocBuffer&) = delete;

    MyAllocBuffer(MyAllocBuffer&& other) noexcept
        : data_(std::exchange(other.data_, nullptr)),
          size_(std::exchange(other.size_, 0)) {}

    MyAllocBuffer& operator=(MyAllocBuffer&& other) noexcept {
        if (this != &other) {
            release();
            data_ = std::exchange(other.data_, nullptr);
            size_ = std::exchange(other.size_, 0);
        }
        return *this;
    }

    void reset(std::size_t count) {
        release();
        if (count == 0) {
            return;
        }
        constexpr std::size_t kAlign = (alignof(T) > 64) ? alignof(T) : 64;
        const std::size_t raw_bytes = count * sizeof(T);
        const std::size_t alloc_bytes = ((raw_bytes + kAlign - 1) / kAlign) * kAlign;
        void* raw = my_aligned_alloc(kAlign, alloc_bytes);
        if (raw == nullptr) {
            throw std::bad_alloc{};
        }
        data_ = static_cast<T*>(raw);
        size_ = count;
        zero();
    }

    void zero() noexcept {
        if (data_ != nullptr) {
            for (std::size_t i = 0; i < size_; ++i) {
                data_[i] = T{};
            }
        }
    }

    void release() noexcept {
        if (data_ != nullptr) {
            my_free(data_);
            data_ = nullptr;
            size_ = 0;
        }
    }

    [[nodiscard]] T* data() noexcept { return data_; }
    [[nodiscard]] const T* data() const noexcept { return data_; }
    [[nodiscard]] std::size_t size() const noexcept { return size_; }
    [[nodiscard]] T& operator[](std::size_t idx) noexcept { return data_[idx]; }
    [[nodiscard]] const T& operator[](std::size_t idx) const noexcept { return data_[idx]; }

private:
    T* data_{nullptr};
    std::size_t size_{0};
};

[[nodiscard]] inline MyAllocStats query_myalloc_stats() noexcept {
    MyAllocStats s{};
    my_alloc_get_stats(&s);
    return s;
}

}  // namespace feed::mem
