#include <iostream>
#include <chrono>
#include <thread>
#include <cstdint>
#include <immintrin.h>
#include <vector>

#include "ringbuffer.hpp"



const uint64_t TOTAL_OPS = 10'000'000;
const size_t batch = 128;

int main(){
    /*===================================
    *  SINGLE-ELEMENT BENCHMARK
    =====================================*/
    auto rb = newRingBuffer(4096);
    if(!rb){
        return 1;
    }

    std::cout<< "Benchmark starts with " << TOTAL_OPS << " items." << std::endl;

    auto startTime = std::chrono::high_resolution_clock::now();

    std::thread producer([&rb](){
        for( uint64_t i = 0; i < TOTAL_OPS; ++i){
            while(!rb->Push(i)){
                #if defined(__x86_64__) || defined(_M_X64) || defined(__i386__) || defined(_M_IX86)
                    _mm_pause();
                #else
                    std::this_thread::yield();
                #endif
            }
        }
    });

    uint64_t checkSum = 0;
    std::thread consumer([&rb, &checkSum](){
        uint64_t poppedCount = 0;
        while(poppedCount < TOTAL_OPS){
            auto item = rb->Pop();
            if( item.has_value()){
                checkSum += item.value();
                poppedCount++;
            }else{
                #if defined(__x86_64__) || defined(_M_X64) || defined(__i386__) || defined(_M_IX86)
                    _mm_pause();
                #else
                    std::this_thread::yield();
                #endif
            }
        }
    });

    producer.join();
    consumer.join();

    auto endTime = std::chrono::high_resolution_clock::now();

    auto duration = std::chrono::duration_cast<std::chrono::milliseconds>(endTime - startTime).count();

    double seconds = duration / 1000.0;
    double opsPerSecond = TOTAL_OPS / seconds;
    double milli = 1'000'000.0;

    std::cout<< "Benchmark finished in: " << duration << " ms." << std::endl;
    std::cout<< "Throughput is: " << opsPerSecond / milli << " Million operations/sec." << std::endl;
    std::cout << "Checksum Verify: " << checkSum << " (Should be 49999995000000)" << std::endl;

    std::cout<<std::endl;
    std::cout << "===========================================================================" <<std::endl;
    std::cout<<std::endl;

    /*========================================
    *  NEW BATCHING BENCHMARK (CHUNKS OF 8-16)
    ===========================================*/

    auto rbBatch = newRingBuffer(4096);
    if(!rbBatch) return 1;

    std::cout << "Batch Benchmark (Chunks of "<< batch << ") starts with " << TOTAL_OPS << " items." << std::endl;

    auto startBatch = std::chrono::high_resolution_clock::now();

    const size_t CLUSTER_SIZE = 10'000;
    const size_t NUM_CLUSTERS = TOTAL_OPS / CLUSTER_SIZE;

    std::vector<uint64_t> latencies;
    latencies.reserve(NUM_CLUSTERS);

    std::thread producer_batch([&rbBatch, &latencies](){
        uint64_t chunk[batch];
        uint64_t i = 0;

        for(size_t c = 0; c < NUM_CLUSTERS; ++c){
            auto cluster_start = std::chrono::high_resolution_clock::now();

            size_t cluster_ops = 0;

            while(cluster_ops < CLUSTER_SIZE){
                size_t toPush = std::min<uint64_t>(batch, CLUSTER_SIZE - cluster_ops);
                for(size_t j = 0; j < toPush; ++j){
                    chunk[j] = i  + j;
                }
                size_t pushed = rbBatch->PushBatch(chunk, toPush);

                if(pushed > 0){
                    i+= pushed;
                    cluster_ops += pushed;
                } else{
                    #if defined(__x86_64__) || defined(_M_X64) || defined(__i386__) || defined(_M_IX86)
                        _mm_pause();
                    #else
                        std::this_thread::yield();
                    #endif
                }
            }

            auto cluster_end = std::chrono::high_resolution_clock::now();
            uint64_t duration_ns = std::chrono::duration_cast<std::chrono::nanoseconds>(cluster_end - cluster_start).count();

            latencies.push_back(duration_ns);
        }
            
    });


    uint64_t checkSumBatch = 0;
    std::thread consumer_batch([&rbBatch, &checkSumBatch](){
        uint64_t chunk[batch];
        uint64_t poppedCount = 0;

        while(poppedCount < TOTAL_OPS){
            size_t popped = rbBatch->PopBatch(chunk, batch);
            if(popped > 0){
                for(size_t j= 0; j < popped; ++j){
                    checkSumBatch += chunk[j];
                }
                poppedCount += popped;
            }else{
                #if defined(__x86_64__) || defined(_M_X64) || defined(__i386__) || defined(_M_IX86)
                    _mm_pause();
                #else
                    std::this_thread::yield();
                #endif
            }
        }
    });
    
    producer_batch.join();
    consumer_batch.join();

    auto endBatch = std::chrono::high_resolution_clock::now();
    auto durationBatch = std::chrono::duration_cast<std::chrono::milliseconds>(endBatch - startBatch).count();    
    
    double secondsBatch = durationBatch / 1000.0;
    double opsPerSecondBatch = TOTAL_OPS / secondsBatch;
    

    std::sort(latencies.begin(), latencies.end());

    size_t p50 = latencies.size() * 0.50;
    size_t p95 = latencies.size() * 0.95;
    size_t p99 = latencies.size() * 0.99;
    size_t p999 = latencies.size() * 0.999;

    std::cout<< "Benchmark finished in: " << durationBatch << " ms." << std::endl;
    std::cout<< "Throughput is: " << opsPerSecondBatch / milli << " Million operations/sec." << std::endl;
    std::cout << "Checksum Verify: " << checkSumBatch << " (Should be 49999995000000)" << std::endl;

    std::cout << "======= Latency per" << CLUSTER_SIZE << " items. (microsecond)=========" <<std::endl;

    std::cout << "p50 (Median)   : " << latencies[p50] / 1000.0 << " us" << std::endl;
    std::cout << "p95 (Tail)     : " << latencies[p95] / 1000.0 << " us" << std::endl;
    std::cout << "p99 (Jitter)   : " << latencies[p99] / 1000.0 << " us" << std::endl;
    std::cout << "p99.9 (Spikes) : " << latencies[p999] / 1000.0 << " us" << std::endl;
    std::cout << "Max Latency    : " << latencies.back() / 1000.0 << " us" << std::endl;
   
    return 0;
}
