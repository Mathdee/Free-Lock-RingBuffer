#pragma once

#include <cstdint>
#include <array>
#include <cstddef>
#include <vector>
#include <iostream>
#include <memory>
#include <atomic>
#include <optional>
#include <algorithm>



struct UnpaddedRingBuffer {
    std::atomic<uint64_t> head = 0;


    std::atomic<uint64_t> tail = 0;

    uint64_t size;
    uint64_t mask;
    std::vector<uint64_t> buf;


    bool Push(uint64_t val){
        uint64_t current_tail = tail.load(std::memory_order_relaxed);
        uint64_t current_head = head.load(std::memory_order_acquire);

        if((current_tail - current_head) >= size){
            return false;
        }

        buf[current_tail & mask] = val;

        tail.store(current_tail + 1, std::memory_order_release);
        return true;
    }
 
    std::optional<uint64_t> Pop(){
        uint64_t current_head = head.load(std::memory_order_relaxed);
        uint64_t current_tail = tail.load(std::memory_order_acquire);

        if ( current_head == current_tail){
            return std::nullopt;
        }

        uint64_t val = buf[current_head & mask];
        head.store(current_head + 1, std::memory_order_release);

        return val;
    }

    size_t PushBatch(const uint64_t* items, size_t count){
        uint64_t current_tail = tail.load(std::memory_order_relaxed);
        uint64_t current_head = head.load(std::memory_order_acquire);

        uint64_t available_space = size - (current_tail - current_head);
        size_t actual_count = std::min<size_t>(count, available_space);
        if(actual_count == 0){
            return 0;
        }

        for(size_t i = 0; i < actual_count; ++i){
            buf[(current_tail+i) & mask] = items[i];
        }

        tail.store(current_tail + actual_count, std::memory_order_release);
        return actual_count;
    }

    size_t PopBatch(uint64_t* items, size_t max_count){
        uint64_t current_head = head.load(std::memory_order_relaxed);
        uint64_t current_tail = tail.load(std::memory_order_acquire);

        uint64_t available_items = (current_tail - current_head);
        size_t actual_count = std::min<size_t>(max_count, available_items);

        if ( actual_count == 0){
            return 0;
        }

        for(size_t i = 0; i < actual_count; ++i){
            items[i] = buf[(current_head+i) & mask];
        }

        head.store(current_head + actual_count, std::memory_order_release);

        return actual_count;
    }

};

struct RingBuffer{

    std::atomic<uint64_t> head = 0;
    std::array<std::byte, 56> _pad0;


    std::atomic<uint64_t> tail = 0;
    std::array<std::byte, 56> _pad1;

    uint64_t size;
    uint64_t mask;
    std::vector<uint64_t> buf;


    bool Push(uint64_t val){
        uint64_t current_tail = tail.load(std::memory_order_relaxed);
        uint64_t current_head = head.load(std::memory_order_acquire);

        if((current_tail - current_head) >= size){
            return false;
        }

        buf[current_tail & mask] = val;

        tail.store(current_tail + 1, std::memory_order_release);
        return true;
    }
 
    std::optional<uint64_t> Pop(){
        uint64_t current_head = head.load(std::memory_order_relaxed);
        uint64_t current_tail = tail.load(std::memory_order_acquire);

        if ( current_head == current_tail){
            return std::nullopt;
        }

        uint64_t val = buf[current_head & mask];
        head.store(current_head + 1, std::memory_order_release);

        return val;
    }

    size_t PushBatch(const uint64_t* items, size_t count){
        uint64_t current_tail = tail.load(std::memory_order_relaxed);
        uint64_t current_head = head.load(std::memory_order_acquire);

        uint64_t available_space = size - (current_tail - current_head);
        size_t actual_count = std::min<size_t>(count, available_space);
        if(actual_count == 0){
            return 0;
        }

        for(size_t i = 0; i < actual_count; ++i){
            buf[(current_tail+i) & mask] = items[i];
        }

        tail.store(current_tail + actual_count, std::memory_order_release);
        return actual_count;
    }

    size_t PopBatch(uint64_t* items, size_t max_count){
        uint64_t current_head = head.load(std::memory_order_relaxed);
        uint64_t current_tail = tail.load(std::memory_order_acquire);

        uint64_t available_items = (current_tail - current_head);
        size_t actual_count = std::min<size_t>(max_count, available_items);

        if ( actual_count == 0){
            return 0;
        }

        for(size_t i = 0; i < actual_count; ++i){
            items[i] = buf[(current_head+i) & mask];
        }

        head.store(current_head + actual_count, std::memory_order_release);

        return actual_count;
    }

};

std::unique_ptr<RingBuffer> newRingBuffer(uint64_t size){
    if( size < 2 || ((size & (size - 1)) != 0)){
        std::cout << "Careful: size must be power of 2. Current size is " << size << std::endl;
        return nullptr;
    }

    auto rb =  std::unique_ptr<RingBuffer>( new RingBuffer());
    
    rb->size = size;
    rb->mask = size-1;
    rb->buf = std::vector<uint64_t>(size);

    return rb;

}


