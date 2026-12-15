# Relay Bandwidth Limit & Buffer Pool (`feat/relay-bandwidth-and-pool`)

Tài liệu ngắn gọn giải thích những thay đổi trên nhánh `feat/relay-bandwidth-and-pool` để trưởng nhóm và các thành viên khác dễ nắm bắt.

## 1. Mục tiêu
- **Giảm cấp phát bộ nhớ** khi relay chuyển tiếp dữ liệu giữa các peer.
- **Giới hạn băng thông** theo từng room để tránh một cặp peer chiếm hết băng thông của relay server.

## 2. Những gì đã làm
1. **Tái sử dụng buffer 32KB (`sync.Pool`)** — [`src/tcp/tcp.go`](tcp.go)
   - Thêm `pipeBufferPool` và `copyWithBuffer` để dùng lại buffer 32KB thay vì cấp phát mới mỗi lần gọi `copyWithProtocolObservation` hoặc copy có rate limit.
2. **Token Bucket Rate Limiter** — [`src/tcp/bandwidth.go`](bandwidth.go)
   - Cài đặt `tokenBucket` (thread-safe) và `rateLimitedReader` để giới hạn tốc độ đọc theo `bytes/sec`.
   - Hai chiều trong cùng một room dùng chung một bucket (giới hạn tổng băng thông trung bình dài hạn của room, với burst mặc định `32KB`).
3. **Cấu hình trên Relay Server** — [`src/tcp/options.go`](options.go), [`src/tcp/tcp.go`](tcp.go)
   - Thêm `WithRelayBandwidthLimit(bytesPerSec int64)` (mặc định `0` = không giới hạn).
   - Khi `relayBandwidthLimit > 0`, `pipeWithProtocolAndLimit` bọc luồng đọc bằng `rateLimitedReader` + `copyWithBuffer`. Khi `= 0`, giữ nguyên `io.Copy` mặc định.
4. **Unit Test & Benchmark** — [`src/tcp/bandwidth_test.go`](bandwidth_test.go)
   - Kiểm tra validation của `WithRelayBandwidthLimit` và tốc độ thực tế của `tokenBucket`.

## 3. Cách chạy kiểm thử
```bash
# Chạy toàn bộ test của relay
go test ./src/tcp/...

# Chạy riêng test giới hạn băng thông
go test -v -run "TestWithRelayBandwidthLimitValidation|TestTokenBucketRateLimit" ./src/tcp/...

# Chạy benchmark buffer pool
go test -bench=BenchmarkPipe -benchmem -run=^$ ./src/tcp/...
```

## 4. Giới hạn hiện tại & Hướng phát triển
- Giới hạn hiện tại áp dụng **độc lập theo từng room** (mỗi room có một bucket riêng), chưa có bucket tổng (global) cho toàn bộ server. Nếu có $N$ room chạy song song, tổng băng thông tối đa có thể đạt $N \times \text{limit}$.

