# Lộ trình & Tiến độ nâng cấp Multi-Relay Failover & Multi-Path cho `croc`

Tài liệu này lưu trữ kiến trúc mục tiêu và tiến độ triển khai 5 giai đoạn nhằm nâng cấp `croc` theo hướng **độ tin cậy cao & chống phụ thuộc 1 relay** (kết hợp Rendezvous Hashing trên Control Plane và Multi-Path Relaying trên Data Plane).

## Tổng quan tiến độ

```text
[x] Phase 0: Cấu hình đa relay & Relay Directory (nền móng)
      │
[x] Phase 1: Rendezvous Hashing + Failover Control Plane (hết chết khi 1 relay sập)
      │
[x] Phase 2: Thương lượng Multi-Path + Sub-room HKDF + Mở data đa relay
      │
[x] Phase 3: Self-Healing ChunkQueue + Lọc trùng Receiver + Cô lập relay lỗi
      │
[x] Phase 4: Chịu lỗi Control giữa phiên + Đồng bộ Web (croc-web) + Test hỗn loạn (-race)
```

---

## Chi tiết từng Phase

### Phase 0: Nền móng cấu hình đa Relay & Relay Directory — **HOÀN THÀNH**
**Mục tiêu:** Cho phép client nhận nhiều relay (cả public lẫn tự host) thay vì ép về đúng 1 `RelayAddress`.

- [x] Mở rộng CLI & `croc.Options`:
  - Thêm cờ `--relays` (`CROC_RELAYS`) và cho phép `--relay` nhận danh sách nhiều địa chỉ phân tách bằng dấu phẩy trong [src/cli/cli.go](file:///home/duong/project/croc/src/cli/cli.go).
  - Thêm `Options.RelayPool []string` trong [src/croc/croc.go](file:///home/duong/project/croc/src/croc/croc.go), chuẩn hóa/khử trùng khi khởi tạo `Client` và đồng bộ `sendRelayFlagValue` trong [src/croc/sender_output.go](file:///home/duong/project/croc/src/croc/sender_output.go).
  - Hỗ trợ lưu/khôi phục `RelayPool` qua `--remember`.
- [x] Nâng cấp [src/publicrelay/directory.go](file:///home/duong/project/croc/src/publicrelay/directory.go):
  - Định nghĩa `Node`, `Directory`, `SignedDirectory`, `DefaultNodes()`, `NormalizeAddress`, `ParseRelayList`.
  - Ký/xác thực Ed25519 (`SignDirectory`, `VerifyDirectory`), cache quyền `0600` (`SaveCachedDirectory`) và fallback an toàn (`LoadDirectoryWithFallback`).
  - *(Mở rộng tùy chọn sau)*: Tích hợp endpoint HTTPS/DNS phát hành directory động vào runtime CLI.
- [x] Bộ test tự động ([src/publicrelay/directory_test.go](file:///home/duong/project/croc/src/publicrelay/directory_test.go), [src/cli/cli_test.go](file:///home/duong/project/croc/src/cli/cli_test.go), [src/croc/sender_output_test.go](file:///home/duong/project/croc/src/croc/sender_output_test.go), [src/croc/croc_test.go](file:///home/duong/project/croc/src/croc/croc_test.go)): **PASS**.

---

### Phase 1: Control Plane — Rendezvous Hashing (HRW) & Failover tự động — **HOÀN THÀNH**
**Mục tiêu:** Hai peer luôn tính ra cùng một bảng xếp hạng `[R1, R2, R3...]` và tự chuyển sang `R2` nếu `R1` chết lúc bắt đầu, lúc đang chờ hoặc lúc reconnect.

- [x] Rendezvous Hashing (`RankRelays`, `GenerateForRankedRelay`) trong [src/codephrase/codephrase.go](file:///home/duong/project/croc/src/codephrase/codephrase.go):
  - Tính `SHA-256(code + "|" + address)` và sắp xếp giảm dần bất biến theo thứ tự đầu vào.
  - Cập nhật `relayForCode` trong [src/sshshare/host.go](file:///home/duong/project/croc/src/sshshare/host.go).
- [x] Đấu nối danh sách dự phòng trong [src/cli/cli.go](file:///home/duong/project/croc/src/cli/cli.go):
  - `assignPublicRelay`, `assignPublicRelayForCode`, `assignCustomRelayPoolForCode` nạp đủ `[R1, R2, R3...]` vào `Options.RelayPool`.
  - Khi gửi với `--relays` không đặt `--code`, probe tìm relay nhanh nhất và sinh mã khớp rank #1.
- [x] Failover kết nối Control trong [src/croc/relay_dial.go](file:///home/duong/project/croc/src/croc/relay_dial.go) & [src/croc/croc.go](file:///home/duong/project/croc/src/croc/croc.go):
  - `connectOrderedRelayControlContext`: thử tuần tự `[R1, R2, R3...]` với timeout riêng mỗi node (`2s`).
  - `connectAndAwaitSenderHandshake`: tự failover sang relay kế tiếp nếu `R1` sập trong lúc Sender đang chờ Receiver.
  - `reconnectRelayAttempt`: giới hạn thời gian dial từng node để nhanh chóng chuyển sang relay dự phòng khi reconnect.
- [x] Bộ test tự động ([src/codephrase/codephrase_test.go](file:///home/duong/project/croc/src/codephrase/codephrase_test.go), [src/cli/cli_test.go](file:///home/duong/project/croc/src/cli/cli_test.go), [src/croc/relay_dial_test.go](file:///home/duong/project/croc/src/croc/relay_dial_test.go), [src/croc/croc_test.go](file:///home/duong/project/croc/src/croc/croc_test.go)): **PASS** (đã chạy với `-race` và `croc_no_tailcat`).

---

### Phase 2: Data Plane — Thương lượng Multi-Path & Sub-room HKDF — **HOÀN THÀNH**
**Mục tiêu:** Khi dùng relay (không đi được LAN trực tiếp và không đi Tailcat P2P), hai bên mở kênh dữ liệu song song qua 2–3 relay độc lập với tên phòng riêng biệt.

- [x] Feature flag `"multipath-relay-v1"` (cùng `"multipath-relay-active-v1"`) trong `pakeFeatures()` ([src/croc/tailcat_negotiation.go](file:///home/duong/project/croc/src/croc/tailcat_negotiation.go)) giữ tương thích ngược với peer cũ và luồng `< 8 MiB` / `OnlyLocal` / LAN trực tiếp.
- [x] Bổ sung message mới trong [src/message/message.go](file:///home/duong/project/croc/src/message/message.go): `TypeMultipathOffer`, `TypeMultipathReady`, `TypeMultipathPathDrop` kèm payload `MultipathPathSpec`, `MultipathOffer`, `MultipathReady`, `MultipathPathDrop` ([src/croc/multipath.go](file:///home/duong/project/croc/src/croc/multipath.go)).
- [x] Thêm `DeriveSubRoom` bằng `HKDF-SHA256` trong [src/pakekey/pakekey.go](file:///home/duong/project/croc/src/pakekey/pakekey.go) tạo tên phòng hex 64 ký tự không liên kết giữa các relay.
- [x] Quản lý đường dữ liệu theo `dataPath` (`PathID`, `RelayAddr`, `Ports`, `Conns`, `Closed`) trong [src/croc/multipath.go](file:///home/duong/project/croc/src/croc/multipath.go) & [src/croc/client_state.go](file:///home/duong/project/croc/src/croc/client_state.go) mở song song tới 2–3 relay độc lập (ưu tiên khác `Operator`, đối soát allow-list bên Receiver và đồng bộ `TypeMultipathReady` trước khi mở rộng slot dữ liệu), tích hợp vào `activateRelayDataChannels` ([src/croc/croc.go](file:///home/duong/project/croc/src/croc/croc.go)) và fallback của `activateStagedTransportSender` ([src/croc/staged_transport.go](file:///home/duong/project/croc/src/croc/staged_transport.go)).
- [x] Bộ test tự động cho Phase 2 ([src/pakekey/pakekey_test.go](file:///home/duong/project/croc/src/pakekey/pakekey_test.go), [src/message/multipath_test.go](file:///home/duong/project/croc/src/message/multipath_test.go), [src/croc/multipath_test.go](file:///home/duong/project/croc/src/croc/multipath_test.go)): **PASS** với `-race` và `-tags croc_no_tailcat` (đã kiểm chứng truyền song song 50 MiB qua 3 relay độc lập chia tải đều, fallback khi rớt bớt relay và fallback từ Tailcat staged).

---

### Phase 3: Self-Healing Chunk Queue & Lọc trùng Receiver — **HOÀN THÀNH**
**Mục tiêu:** 1 relay rớt kết nối hoặc bị sửa gói tin giữa chừng thì các relay còn lại tự động gửi bù, không đứt phiên và không hỏng file.

- [x] Nâng cấp `requestedChunkQueue` ([src/croc/chunk_queue.go](file:///home/duong/project/croc/src/croc/chunk_queue.go)): `requeue`, `inFlight` theo `pathID`, `RegisterPath`/`UnregisterPath`, `ClaimForPath`, `Ack` lô (kèm `TypeMultipathAck` trong [src/message/message.go](file:///home/duong/project/croc/src/message/message.go)), `DropPath`, và *Hedged Retry* theo `2 × medianRTT` ở cuối file.
- [x] Cô lập lỗi theo `pathID` trong `sendData` ([src/croc/croc.go](file:///home/duong/project/croc/src/croc/croc.go)): gọi `DropPath` + `isolateMultipathPath` ([src/croc/multipath.go](file:///home/duong/project/croc/src/croc/multipath.go)) gửi `TypeMultipathPathDrop`; chỉ báo `transferDisconnectError` khi `remaining == 0`.
- [x] Chống đếm trùng chunk bằng `receiveChunkTracker` bitmap theo `chunkIndex` và cô lập relay bơm gói lỗi AEAD/giải nén/bounds trong `receiveData` ([src/croc/croc.go](file:///home/duong/project/croc/src/croc/croc.go)).
- [x] Bộ test tự động `-race` cho Phase 3 ([src/croc/phase3_self_healing_test.go](file:///home/duong/project/croc/src/croc/phase3_self_healing_test.go), [src/message/multipath_test.go](file:///home/duong/project/croc/src/message/multipath_test.go)): kiểm chứng unit `DropPath`/hedging/cancel, lọc trùng bitmap, giết 1–2/3 relay giữa chừng và bơm rác AEAD vào relay, chạy cùng toàn bộ `go test -race ./src/croc`.

---

### Phase 4: Dự phòng Control giữa phiên, Web Client & Kiểm thử hỗn loạn — **HOÀN THÀNH**
**Mục tiêu:** Chống đứt kênh Control giữa phiên khi `R1` chết trong lúc data chảy qua `R2, R3`, đồng bộ frontend Web và chaos testing toàn diện.

- [x] Chống đứt kênh Control giữa phiên ([src/croc/control_failover.go](file:///home/duong/project/croc/src/croc/control_failover.go), [src/croc/croc.go](file:///home/duong/project/croc/src/croc/croc.go), [src/croc/tailcat_negotiation.go](file:///home/duong/project/croc/src/croc/tailcat_negotiation.go), [src/message/message.go](file:///home/duong/project/croc/src/message/message.go)):
  - Thương lượng `controlFailoverFeature` (`"ctrl-failover-v1"`).
  - Khi kênh Control trên `R1` đứt sau PAKE (`ChannelSecured == true`), vòng đọc Control trong `transfer()` tự gọi `failoverControlMidSession` gặp lại peer ở phòng HKDF `"control-failover"` trên relay dự phòng `[R2, R3...]` trong khi các luồng data đang chảy vẫn chạy liên tục.
  - Trao đổi `TypeControlSync` (`ControlSync{ActivePaths, FileIndex, FileDone, TransferCompleted}`) để đồng bộ lại danh sách đường truyền còn sống và trạng thái đóng/chuyển file nếu `TypeCloseSender`/`TypeCloseRecipient` bị rớt đúng lúc `R1` chết.
- [x] Đồng bộ `croc-web` ([web/src/protocol/relay-ranking.ts](file:///home/duong/project/croc/web/src/protocol/relay-ranking.ts), [web/src/codephrase.ts](file:///home/duong/project/croc/web/src/codephrase.ts), [web/src/public-relay.ts](file:///home/duong/project/croc/web/src/public-relay.ts), [web/src/protocol/relay.ts](file:///home/duong/project/croc/web/src/protocol/relay.ts), [web/src/protocol/client.ts](file:///home/duong/project/croc/web/src/protocol/client.ts), [web/src/protocol/ssh.ts](file:///home/duong/project/croc/web/src/protocol/ssh.ts), [web/src/App.tsx](file:///home/duong/project/croc/web/src/App.tsx)):
  - Cài đặt `rankRelays` & `rankedRelayIndices` bằng Rendezvous Hashing `SHA-256(code + "|" + address)` trùng từng byte với Go CLI, cùng `generateCodeForRankedRelay` và `connectRankedRelay` tự failover qua các relay theo thứ tự xếp hạng trong `sendFiles`, `receiveFiles` và `ssh`.
  - Bổ sung method `"rankRelays"` trong Go↔JS oracle ([web/testdata/oracle/main.go](file:///home/duong/project/croc/web/testdata/oracle/main.go)) và unit/interop tests trong [web/src/public-relay.test.ts](file:///home/duong/project/croc/web/src/public-relay.test.ts) & [web/src/protocol/native-interop.test.ts](file:///home/duong/project/croc/web/src/protocol/native-interop.test.ts) *(chạy `npm test` trong `web/` sau khi cài `node_modules`)*.
- [x] Kiểm thử hỗn loạn & toàn hệ thống ([src/croc/phase4_chaos_test.go](file:///home/duong/project/croc/src/croc/phase4_chaos_test.go)):
  - `TestPhase4ControlSyncHandlesMissedCloseAndPathReconciliation`, `TestPhase4MidSessionControlFailoverPrimaryRelayKilled`, `TestPhase4RandomizedChaosThreeRelaysWithThrottle` (giết kép R1+R3 và R2+R1 kèm `--throttleUpload`), `TestPhase4WebOracleRankRelaysMatchesGo`, cùng toàn bộ `go test -race ./...`, `web/testdata/oracle` và `-tags croc_no_tailcat`.
