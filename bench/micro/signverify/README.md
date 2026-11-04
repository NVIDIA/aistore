The sign verify code needs to frequently read the pointer to the current signing policy snapshot `cur` and atomically increment a counter `nonce` when creating signed messages.

```go
type svState struct {
    cur   atomic.Pointer[_sv] // e.g 8 bytes
    nonce atomic.Uint64       // e.g 8 bytes
}
```

The importance piece to understand here for this bench is that we are reading and writing frequently to two different fields in a struct. It is important to note that the reader does not access `nonce`, and the writer does not need `cur`. This access pattern may seem benign, but can actually cause problems.

To jog our memory on CPU caches, caches store items as cache lines with a specific granularity. When filling the cache from DRAM (e.g from a memory read), the cache fills the entire line. Assume that we have 64 byte cache lines, and our fields both take 8 bytes. As long as our struct starts at byte 48 or before in the line, then both fields will share a cache line.

Just like reading and writing to the same unit can cause race conditions in a line of code, reading and writing to the same cache line can cause coherency issues. If we have two cores, each with it's own copy of the cache line, and one core makes a write to `nonce` it invalidates the cache line on the other core (keeping the cache coherent, but adding lots of overhead). Then, if the other core tries to read from the line, it misses and has to either retrieve the line from the other core, higher level cache, or even go to DRAM worst case.

This is known as false sharing and happens when different variables (unrelated) interfere with each other because they share the hardware's coherence unit. Therefore, the simple solution here is to ensure that they don't share the same cache line. By adding some padding to the struct, each line pad fills in the rest of the cache line, ensuring that `cur` and `nonce` land on separate cache lines.

```go
type svState struct {
    cur   atomic.Pointer[_sv]
    _     cpu.CacheLinePad
    nonce atomic.Uint64
    _     cpu.CacheLinePad
}
```

This subtle change prevents a writer from invalidating the readers cache line, improving access latency for the reader. When we bench this change across a different number of CPUs/readers, we observe considerable speedup in throughput (below was tested on AMD EPYC Genoa VM, 16 vCPUs, Linux/amd64, Go 1.27.0, 10 runs, median).

| CPUs | Readers | Runs (unpadded/padded) | Unpadded ns/read | Padded ns/read | Ratio |
| ---: | ------: | --------------------: | ---------------: | -------------: | ----: |
| 1 | 1 | 10/10 | 1.376 | 1.231 | 1.12× |
| 2 | 1 | 10/10 | 1.559 | 0.634 | 2.46× |
| 4 | 3 | 10/10 | 0.751 | 0.210 | 3.57× |
| 8 | 7 | 10/10 | 0.355 | 0.096 | 3.71× |

You can reproduce these results with the following command:

```bash
go test ./bench/micro/signverify \
  -run '^$' -bench . -benchmem -benchtime=1s -count=10 -cpu=1,2,4,8
```
