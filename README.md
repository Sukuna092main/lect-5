# Lecture 05 – Two-Phase Commit (2PC) Simulator

## Thông tin chung

| Mục | Thông tin |
| :--- | :--- |
| **Trường / Khoa** | Khoa Công nghệ Thông tin 2, Học viện Công nghệ Bưu chính Viễn thông – Phân viện Thành phố Hồ Chí Minh (PTITHCM) |
| **Môn học phần** | `INT1405` – Hệ thống Phân tán (Distributed Systems) |
| **Sinh viên thực hiện** | Võ Nguyễn Bảo Hưng |
| **Mã sinh viên (MSSV)** | `N23DCCN092` |
| **Email sinh viên** | `n23dccn092@student.ptithcm.edu.vn` |

---

## Mô tả bài tập

- **Chương / Bài giảng:** Chương 5 (Lecture 05 – Transactions and Fault Tolerance)
- **Nhóm bài tập:** Group 2 – Midterm Exam Labs
- **Tên bài tập:** Two-Phase Commit (2PC) Simulator
- **Ngôn ngữ / Stack:** Python 3 (TCP Sockets + Synchronous WAL, thư viện chuẩn)
- **Yêu cầu kỹ thuật cốt lõi:** 1 Coordinator + 3 Participant socket servers with synchronous Write-Ahead Logging (WAL) and abort/reboot recovery.
- **Sản phẩm bàn giao (Deliverables):** Coordinator & participant code, WAL log files, failure injection trace, design report.
- **Tiêu chí đánh giá (Rubric – 10 điểm):**
  - **2PC Protocol & State Machines (40%):** Correct `VOTE_REQUEST`, `GLOBAL_COMMIT`, and `GLOBAL_ABORT` state transitions.
  - **Stable Storage Write-Ahead Logging (30%):** Synchronous append of state transitions to local WAL files before sending.
  - **Failure Injection & Log Recovery Test (20%):** Simulates participant `VOTE_ABORT` and crash/reboot WAL recovery.
  - **Design Report & Documentation (10%):** Well-structured documentation explaining blocking limits and recovery.

---

## Hướng dẫn cài đặt và thực thi

1. **Cài đặt:** Yêu cầu **Python 3.10+** (không cần thư viện ngoài).
2. **Khởi chạy 4 socket server trên 4 terminal riêng (trong thư mục `lect5/`):**
   ```bash
   cd lect5
   python two_pc.py p1
   python two_pc.py p2
   python two_pc.py p3
   python two_pc.py coordinator
   ```
3. **Chạy các kịch bản từ terminal thứ 5 (Client CLI):**
   ```bash
   python two_pc.py run 201                         # Commit toàn bộ
   python two_pc.py run 202                         # Khi P3 chạy với --abort -> Global Abort
   python two_pc.py run 203 --crash before-decision # Crash trước quyết định -> reboot coordinator
   python two_pc.py run 204 --crash after-decision  # Crash sau quyết định -> reboot coordinator
   python two_pc.py status                          # Kiểm tra trạng thái các node
   ```

---

## Ảnh chụp màn hình kết quả chạy chương trình

**Client CLI (chạy `Tx 201` commit, `Tx 202` crash & kiểm tra phục hồi):**

![Client CLI Lecture 05](screenshots/client.png)

**Coordinator (WAL, tiêm lỗi crash trước quyết định & phục hồi `GLOBAL_ABORT`):**

![Coordinator Lecture 05](screenshots/coordinator.png)

**Participants (`p1`, `p2`, `p3`):**

![Participant P1 Lecture 05](screenshots/p1.png)

![Participant P2 Lecture 05](screenshots/p2.png)

![Participant P3 Lecture 05](screenshots/p3.png)

---

## Báo cáo kỹ thuật & Kết quả thực nghiệm chi tiết

**Mã nguồn:** [two_pc.py](two_pc.py)  
**Ngôn ngữ và môi trường:** Python 3, TCP socket trên localhost, thao tác kiểm thử bằng Bash.

## 1. Mục tiêu

Xây dựng bộ mô phỏng Two-Phase Commit (2PC) để các bên tham gia một giao dịch phân tán thống nhất quyết định COMMIT hoặc ABORT. Chương trình minh họa hai pha bỏ phiếu và quyết định, cách ghi Write-Ahead Log (WAL), hiện tượng blocking và phục hồi sau khi tiến trình bị tắt.

Các chức năng chính:

- Một coordinator socket server và ba participant socket server.
- Ghi đồng bộ các thay đổi trạng thái vào file WAL cục bộ.
- Mô phỏng participant bỏ phiếu ABORT.
- Mô phỏng coordinator bị tắt và khôi phục quyết định từ log khi khởi động lại.
- Kiểm tra bằng thao tác tay, đối chiếu trạng thái các node và nội dung WAL.

Phạm vi thực hiện là mô phỏng trạng thái giao thức. Chương trình không thực hiện cập nhật dữ liệu, COMMIT hoặc ROLLBACK trên một database thật.

## 2. Kiến trúc và tổ chức mã nguồn

### 2.1. Các tiến trình và kênh truyền

```text
                     Client CLI
                         |
                    EXECUTE(tx)
                         |
                         v
              +-----------------------+
              | Coordinator TCP server|
              |    127.0.0.1:5000     |
              |   coordinator.jsonl   |
              +-----------+-----------+
                          |
            +-------------+-------------+
            |             |             |
            v             v             v
      +-----------+ +-----------+ +-----------+
      | P1 server | | P2 server | | P3 server |
      |   :5001   | |   :5002   | |   :5003   |
      | p1.jsonl  | | p2.jsonl  | | p3.jsonl  |
      +-----------+ +-----------+ +-----------+

Coordinator -> Participant: VOTE_REQUEST, GLOBAL_COMMIT/GLOBAL_ABORT
Participant -> Coordinator: VOTE_COMMIT/VOTE_ABORT, ACK
Participant -> Coordinator khi phuc hoi: DECISION(tx)
```

Bốn server chạy trong bốn tiến trình Python riêng. Mỗi tiến trình có bộ nhớ và file WAL riêng; không trao đổi trạng thái qua biến toàn cục dùng chung giữa các tiến trình.

Các cổng mặc định được tính bằng `base + index(role)`, với `base = 5000` và thứ tự role là `coordinator`, `p1`, `p2`, `p3`. Có thể đổi nhóm cổng bằng `--base`, nhưng các tiến trình và client phải dùng cùng giá trị.

### 2.2. Thành phần cài đặt

| Thành phần | Vai trò |
| --- | --- |
| `rpc()` | Mở kết nối TCP, gửi một message JSON kết thúc bằng newline và đọc một phản hồi. |
| `WAL.__init__()` | Đọc WAL, dựng lại trạng thái mới nhất của từng giao dịch và xử lý phần bản ghi cuối chưa hoàn chỉnh. |
| `WAL.append()` | Ghi bản ghi, gọi `flush()` và `os.fsync()` trước khi cập nhật trạng thái trong bộ nhớ. |
| `Node.execute()` | Thực hiện hai pha tại coordinator và hỗ trợ tiêm lỗi tại hai thời điểm. |
| `Node.handle()` | Xử lý yêu cầu trạng thái, bỏ phiếu, quyết định và phục hồi. |
| `Node.decide()` | Kiểm tra chuyển trạng thái của participant, ghi quyết định và trả ACK. |
| `Node.broadcast()` | Gửi quyết định tới ba participant, ghi nhận những node chưa phản hồi trong `pending`. |
| `Node.recover()` | Khôi phục giao dịch dựa trên WAL và trao đổi quyết định qua socket. |
| `Handler`, `Server`, `main()` | Nhận kết nối, phân tích lệnh và chạy server hoặc client CLI. |

Server sử dụng `socketserver.TCPServer`, xử lý lần lượt các kết nối. Coordinator gửi yêu cầu tới từng participant theo thứ tự; thao tác gửi tới cả nhóm được mô phỏng bằng vòng lặp, không dùng multicast ở tầng mạng.

### 2.3. Giao thức message

Ví dụ yêu cầu bỏ phiếu:

```json
{"type": "VOTE_REQUEST", "tx": "101"}
```

Ví dụ phản hồi:

```json
{"ok": true, "vote": "VOTE_COMMIT"}
```

| Loại message | Hướng truyền và ý nghĩa |
| --- | --- |
| `EXECUTE` | Client yêu cầu coordinator thực hiện giao dịch. |
| `VOTE_REQUEST` | Coordinator yêu cầu participant chuẩn bị và bỏ phiếu. |
| `GLOBAL_COMMIT`, `GLOBAL_ABORT` | Coordinator gửi quyết định cuối; participant ghi WAL rồi phản hồi ACK. |
| `DECISION` | Participant hỏi coordinator về quyết định khi phục hồi từ READY. |
| `STATUS` | Client đọc trạng thái hiện tại của một node. |
| `RECOVER` | Yêu cầu node thực hiện lại logic phục hồi; lệnh CLI `recover` gửi yêu cầu này tới coordinator. |

`VOTE_COMMIT` và `VOTE_ABORT` được truyền trong trường `vote` của phản hồi. Mã giao dịch `tx` là chuỗi không rỗng, tối đa 64 ký tự.

## 3. Giao thức 2PC và máy trạng thái

### 3.1. Pha 1: Voting

Coordinator ghi `START_2PC` xuống WAL trước khi gửi `VOTE_REQUEST` tới ba participant.

Participant kiểm tra trạng thái cục bộ:

- Nếu có thể chuẩn bị: ghi `VOTE_COMMIT`, chuyển sang READY và trả phiếu đồng ý.
- Nếu bật cờ `--abort`, hoặc đang giữ một giao dịch khác ở READY: ghi `VOTE_ABORT` và trả phiếu từ chối.

`VOTE_COMMIT` là lời hứa đã chuẩn bị và sẽ chờ quyết định chung, chưa phải COMMIT giao dịch.

### 3.2. Pha 2: Decision

Coordinator chọn:

```text
Tất cả ba phiếu đều là VOTE_COMMIT -> GLOBAL_COMMIT
Có VOTE_ABORT hoặc thiếu phiếu     -> GLOBAL_ABORT
```

Coordinator ghi quyết định xuống WAL trước khi gửi tới các participant. Mỗi participant kiểm tra chuyển trạng thái, ghi quyết định cuối rồi trả ACK.

2PC yêu cầu tất cả participant đồng ý để commit, không áp dụng quy tắc đa số. Hai phiếu đồng ý và một phiếu từ chối vẫn dẫn tới ABORT.

### 3.3. Máy trạng thái

```text
Coordinator:
INIT -> START_2PC / WAIT -> GLOBAL_COMMIT
                         -> GLOBAL_ABORT

Participant:
INIT -> VOTE_COMMIT / READY -> GLOBAL_COMMIT
                            -> GLOBAL_ABORT
INIT -> VOTE_ABORT          -> GLOBAL_ABORT
```

`VOTE_COMMIT` trong WAL là trạng thái bền vững tương ứng READY. Một participant ở trạng thái này không tự abort chỉ vì không liên lạc được với coordinator.

### 3.4. Gửi lại message và quyết định bất biến

Mã nguồn xử lý việc gửi lại theo hướng idempotent:

- Nếu coordinator đã có giao dịch, nó gửi lại quyết định hiện có thay vì bắt đầu vòng bỏ phiếu mới.
- Participant nhận lại đúng quyết định cuối sẽ trả ACK mà không ghi thêm bản ghi trùng.
- Participant từ chối quyết định trái với quyết định cuối đã có.
- Participant chỉ chấp nhận `GLOBAL_COMMIT` nếu đã ghi `VOTE_COMMIT` cho giao dịch đó.

Các đặc điểm này hỗ trợ phục hồi khi message hoặc ACK bị mất. Đây là mô tả hành vi cài đặt; phần kết quả thực nghiệm ở mục 6 tập trung vào bốn tình huống đã kiểm thử tay.

## 4. Write-Ahead Logging và phục hồi

### 4.1. Quy tắc ghi bền vững

Mỗi node có một WAL dạng JSON Lines trong thư mục `wal`. Một bản ghi có dạng:

```json
{"tx": "101", "state": "VOTE_COMMIT"}
```

Thứ tự ghi trong `WAL.append()`:

```python
stream.write(json.dumps({'tx': tx, 'state': state}) + '\n')
stream.flush()
os.fsync(stream.fileno())
```

`flush()` đẩy bộ đệm Python xuống hệ điều hành; `fsync()` yêu cầu đồng bộ dữ liệu file xuống thiết bị lưu trữ. Sau khi hoàn tất, chương trình mới cập nhật trạng thái trong bộ nhớ và cho phép gửi thông báo tương ứng.

Nếu ghi WAL gặp lỗi I/O, tiến trình kết thúc thay vì tiếp tục trả phiếu hoặc ACK cho một trạng thái chưa được lưu bền vững.

Khi khởi động, chương trình đọc các bản ghi hoàn chỉnh theo thứ tự để lấy trạng thái mới nhất của từng giao dịch. Phần đuôi chưa có newline bị cắt bỏ trước khi ghi tiếp. Bản ghi hoàn chỉnh nhưng JSON không hợp lệ không được âm thầm bỏ qua.

### 4.2. Quy tắc phục hồi

| Node và trạng thái WAL | Cách xử lý |
| --- | --- |
| Coordinator có `START_2PC`, chưa có quyết định cuối | Ghi `GLOBAL_ABORT` và gửi tới participant. |
| Coordinator đã có `GLOBAL_COMMIT` hoặc `GLOBAL_ABORT` | Giữ nguyên và gửi lại quyết định đã ghi. |
| Participant có `VOTE_COMMIT` | Hỏi coordinator bằng message `DECISION`. |
| Participant hỏi được quyết định cuối | Ghi quyết định đó và kết thúc chờ. |
| Participant chưa hỏi được quyết định cuối | Giữ READY/BLOCKED, không tự quyết định. |
| Participant đã có quyết định cuối | Dựng lại trạng thái cuối từ WAL. |

`recover()` chạy khi server khởi động. Bản cài đặt không có bộ lập lịch retry nền; có thể dùng lệnh CLI `recover` để coordinator gửi lại quyết định tới các participant vừa hoạt động trở lại.

Nếu phản hồi chứa `pending` khác rỗng, quyết định đã được coordinator ghi nhưng vẫn còn participant chưa xác nhận. Trường hợp này cần phân biệt với việc tất cả participant đã ghi quyết định và ACK.

## 5. Quy trình kiểm thử tay bằng Bash

Các lệnh dưới đây mô tả quy trình thực nghiệm với giao dịch `101` đến `104`. Khi lặp lại trên WAL đã có các mã này, dùng mã mới tương ứng, ví dụ `201` đến `204`; mã giao dịch cũ sẽ được xử lý như yêu cầu gửi lại, không chạy lại các điểm tiêm lỗi.

### 5.1. Khởi động hệ thống

Từ thư mục gốc repository, trong mỗi terminal chuyển tới:

```bash
cd lect5
```

Chạy bốn server trong bốn terminal riêng:

```bash
# Terminal 1
python two_pc.py p1
```

```bash
# Terminal 2
python two_pc.py p2
```

```bash
# Terminal 3
python two_pc.py p3
```

```bash
# Terminal 4
python two_pc.py coordinator
```

Terminal thứ năm dùng để chạy client. Tất cả server dùng cùng thư mục làm việc để các đường dẫn WAL mặc định nằm trong `lect5/wal`.

### 5.2. Tình huống 1: Tất cả đồng ý COMMIT

```bash
python two_pc.py run 101
python two_pc.py status
cat wal/coordinator.jsonl
cat wal/p1.jsonl
```

Kết quả cần đối chiếu: coordinator có `START_2PC` rồi `GLOBAL_COMMIT`; mỗi participant có `VOTE_COMMIT` rồi `GLOBAL_COMMIT`.

### 5.3. Tình huống 2: P3 bỏ phiếu ABORT

Dừng P3 bằng `Ctrl+C`, khởi động lại tại terminal của P3:

```bash
python two_pc.py p3 --abort
```

Tại client:

```bash
python two_pc.py run 102
python two_pc.py status
cat wal/p3.jsonl
```

Kết quả cần đối chiếu: P3 ghi `VOTE_ABORT`; coordinator và cả ba participant kết thúc với `GLOBAL_ABORT`.

Sau tình huống này, dừng P3 và khởi động lại không có cờ `--abort` trước khi thực hiện hai tình huống tiếp theo:

```bash
python two_pc.py p3
```

### 5.4. Tình huống 3: Coordinator chết trước khi ghi quyết định

```bash
python two_pc.py run 103 --crash before-decision
python two_pc.py status
cat wal/coordinator.jsonl
cat wal/p1.jsonl
```

Cờ tiêm lỗi làm coordinator gọi `os._exit(99)` sau khi thu phiếu nhưng trước khi ghi quyết định cuối. Client có thể báo coordinator đóng kết nối; đây là hành vi dự kiến của tình huống.

Trạng thái cần quan sát trước phục hồi: coordinator mới ghi `START_2PC`; các participant đã ghi `VOTE_COMMIT` và đang READY.

Khởi động lại coordinator trong terminal server của nó:

```bash
python two_pc.py coordinator
```

Sau đó kiểm tra tại client:

```bash
python two_pc.py status
cat wal/coordinator.jsonl
cat wal/p1.jsonl
```

Kết quả sau phục hồi: coordinator bổ sung `GLOBAL_ABORT`, gửi quyết định và các participant cũng ghi `GLOBAL_ABORT`.

### 5.5. Tình huống 4: Coordinator chết sau khi ghi COMMIT

```bash
python two_pc.py run 104 --crash after-decision
cat wal/coordinator.jsonl
cat wal/p1.jsonl
```

Coordinator bị tắt sau khi ghi bền vững `GLOBAL_COMMIT`, trước khi gửi quyết định. Trạng thái cần quan sát trước phục hồi: coordinator đã có COMMIT, các participant vẫn ở READY.

Khởi động lại coordinator:

```bash
python two_pc.py coordinator
```

Kiểm tra:

```bash
python two_pc.py status
cat wal/coordinator.jsonl
cat wal/p1.jsonl
```

Coordinator phải gửi lại COMMIT đã có, không được đổi sang ABORT. Sau phục hồi, cả ba participant ghi `GLOBAL_COMMIT`.

Có thể theo dõi WAL trong lúc thao tác bằng:

```bash
tail -f wal/coordinator.jsonl
```

Nếu một participant vắng mặt khi coordinator gửi quyết định, khởi động lại participant rồi yêu cầu coordinator gửi lại:

```bash
python two_pc.py recover
```

## 6. Kết quả thực nghiệm từ WAL

### 6.1. Nguồn bằng chứng

Sau khi hoàn tất các tình huống, đối chiếu bốn file:

- [coordinator.jsonl](wal/coordinator.jsonl)
- [p1.jsonl](wal/p1.jsonl)
- [p2.jsonl](wal/p2.jsonl)
- [p3.jsonl](wal/p3.jsonl)

Tại thời điểm lập báo cáo, mỗi file có 8 bản ghi, tổng cộng 32 bản ghi cho bốn giao dịch. Trạng thái cuối được xác định bằng bản ghi mới nhất của từng mã giao dịch trên từng node.

WAL hiện tại ghi mã giao dịch và trạng thái, không có timestamp hay marker riêng cho thời điểm tiến trình bị tắt. Do đó, các trích đoạn sau xác nhận lịch sử trạng thái và kết quả sau phục hồi; thời điểm tiêm lỗi được mô tả theo thao tác kiểm thử và vị trí tiêm lỗi trong mã nguồn.

### 6.2. WAL của coordinator

```json
{"tx": "101", "state": "START_2PC"}
{"tx": "101", "state": "GLOBAL_COMMIT"}
{"tx": "102", "state": "START_2PC"}
{"tx": "102", "state": "GLOBAL_ABORT"}
{"tx": "103", "state": "START_2PC"}
{"tx": "103", "state": "GLOBAL_ABORT"}
{"tx": "104", "state": "START_2PC"}
{"tx": "104", "state": "GLOBAL_COMMIT"}
```

### 6.3. WAL của P3

```json
{"tx": "101", "state": "VOTE_COMMIT"}
{"tx": "101", "state": "GLOBAL_COMMIT"}
{"tx": "102", "state": "VOTE_ABORT"}
{"tx": "102", "state": "GLOBAL_ABORT"}
{"tx": "103", "state": "VOTE_COMMIT"}
{"tx": "103", "state": "GLOBAL_ABORT"}
{"tx": "104", "state": "VOTE_COMMIT"}
{"tx": "104", "state": "GLOBAL_COMMIT"}
```

P1 và P2 đều ghi `VOTE_COMMIT` trong bốn giao dịch, nhưng cùng chuyển sang `GLOBAL_ABORT` ở giao dịch `102` và `103`. Điều này cho thấy phiếu đồng ý không đồng nghĩa với quyết định commit cục bộ.

### 6.4. Bảng kết quả cuối

| Giao dịch | Tình huống kiểm thử | Coordinator | P1 | P2 | P3 |
| --- | --- | --- | --- | --- | --- |
| `101` | Tất cả đồng ý | COMMIT | COMMIT | COMMIT | COMMIT |
| `102` | P3 bỏ phiếu ABORT | ABORT | ABORT | ABORT | ABORT |
| `103` | Coordinator chết trước quyết định, sau đó phục hồi | ABORT | ABORT | ABORT | ABORT |
| `104` | Coordinator chết sau khi ghi COMMIT, sau đó phục hồi | COMMIT | COMMIT | COMMIT | COMMIT |

Trong bảng, COMMIT và ABORT lần lượt viết gọn cho `GLOBAL_COMMIT` và `GLOBAL_ABORT`. Kết quả WAL của cả bốn node thống nhất trên cả bốn giao dịch, không có quyết định cuối trái ngược giữa các node trong các tình huống đã thực hiện.

### 6.5. Console Trace Tiêm lỗi & Phục hồi (Failure Injection Trace)

Toàn bộ log console của coordinator, 3 participant và client CLI qua 4 tình huống (bao gồm trạng thái `READY/BLOCKED` khi coordinator sập và phục hồi sau khởi động lại) được lưu tại [failure_trace.log](failure_trace.log). Trích đoạn hai kịch bản tiêm lỗi:

```text
=== SCENARIO 3: COORDINATOR CRASH BEFORE DECISION + REBOOT RECOVERY (tx=103) ===
[coordinator] Tx 103: WAL START_2PC
[coordinator] Tx 103: p1 -> VOTE_COMMIT
[coordinator] Tx 103: p2 -> VOTE_COMMIT
[coordinator] Tx 103: p3 -> VOTE_COMMIT
[coordinator] CRASH before durable decision
--- status while coordinator is DOWN (participants READY/BLOCKED) ---
coordinator UNAVAILABLE: timed out
p1 {'101': 'GLOBAL_COMMIT', '102': 'GLOBAL_ABORT', '103': 'VOTE_COMMIT'}
p2 {'101': 'GLOBAL_COMMIT', '102': 'GLOBAL_ABORT', '103': 'VOTE_COMMIT'}
p3 {'101': 'GLOBAL_COMMIT', '102': 'GLOBAL_ABORT', '103': 'VOTE_COMMIT'}
--- coordinator reboot recovery ---
[coordinator] Tx 103: WAL GLOBAL_ABORT
[coordinator] Tx 103: ACK from p1 / p2 / p3
=> All 4 nodes converged on '103': 'GLOBAL_ABORT'

=== SCENARIO 4: COORDINATOR CRASH AFTER DECISION + REBOOT RECOVERY (tx=104) ===
[coordinator] Tx 104: WAL START_2PC
[coordinator] Tx 104: p1 -> VOTE_COMMIT / p2 -> VOTE_COMMIT / p3 -> VOTE_COMMIT
[coordinator] Tx 104: WAL GLOBAL_COMMIT
[coordinator] CRASH after durable decision, before broadcast
--- status while coordinator is DOWN (participants READY/BLOCKED) ---
p1..p3: {'104': 'VOTE_COMMIT'}
--- coordinator reboot recovery ---
[coordinator] Tx 104: ACK from p1 / p2 / p3
=> All 4 nodes converged on '104': 'GLOBAL_COMMIT'
```

## 7. Phân tích khả năng chịu lỗi và phục hồi

### 7.1. Giới hạn số bản sao khi k = 2

Với số lỗi tối đa `k = 2`:

- Crash-stop, để còn ít nhất một bản sao sống sau hai lỗi: `N = k + 1 = 3`.
- Byzantine agreement theo mô hình giới hạn cổ điển `3k + 1`: `N = 3k + 1 = 7`.

Các giới hạn phụ thuộc vào mô hình và yêu cầu giao thức. Công thức crash-stop `k + 1` nêu trên không có nghĩa một nhóm đồng thuận đa số như Raft gồm ba node vẫn tiếp tục ghi được khi mất hai node.

### 7.2. Tính availability

Với `MTTF = 990 giờ`, `MTTR = 10 giờ`:

```text
A = MTTF / (MTTF + MTTR)
  = 990 / (990 + 10)
  = 0.99
  = 99.0%
```

### 7.3. Khi nào 2PC bị blocking?

Một tình huống gây blocking là coordinator bị tắt khi các participant đã bỏ phiếu COMMIT và đang READY, trong khi các node còn lại không xác định được quyết định cuối. Nếu một participant khác cũng bị tắt, những node đang sống càng không thể thu thập đầy đủ thông tin để kết thúc an toàn.

Điều kiện cốt lõi là thiếu thông tin đủ để quyết định: không thể tự commit vì có thể có participant đã từ chối, và không thể tự abort vì có thể quyết định COMMIT đã được ghi hoặc gửi tới nơi khác. Trong mô phỏng này, participant READY chỉ hỏi coordinator, nên coordinator không khả dụng đã đủ khiến nó tiếp tục chờ; không bắt buộc phải có thêm một participant bị tắt.

Coordinator phục hồi có thể đọc WAL của chính nó để phân biệt chưa có quyết định với đã có quyết định. Participant không thể suy ra sự khác biệt đó chỉ bằng timeout.

### 7.4. Vì sao checkpoint độc lập gây Domino Effect?

Checkpoint độc lập có thể không tạo thành một trạng thái toàn cục nhất quán. Ví dụ, checkpoint của P2 ghi nhận đã nhận message từ P1, nhưng sau khi P1 rollback, sự kiện gửi message đó không còn trong trạng thái của P1.

Để loại bỏ trạng thái có nhận mà không có gửi, P2 phải rollback về trước lần nhận. Việc rollback này có thể làm mất những sự kiện gửi khác của P2, buộc các tiến trình phụ thuộc tiếp tục rollback. Chuỗi phụ thuộc có thể kéo hệ thống lùi về trạng thái ban đầu, gọi là Domino Effect.

Checkpoint phối hợp hướng tới một recovery line nhất quán, tránh chuỗi rollback do các checkpoint không khớp nhau.

## 8. Phạm vi và hạn chế

Các giới hạn của phiên bản mô phỏng:

- Thành viên cố định gồm một coordinator và ba participant trên localhost.
- Chỉ mô phỏng trạng thái giao dịch; cờ `--abort` không phải lỗi khóa phát sinh từ database thật.
- Kiểm tra có giao dịch READY khác là mô hình giữ một tài nguyên chung ở mức node, chưa phải hệ thống quản lý khóa theo từng bản ghi.
- Coordinator đơn lẻ có thể làm giao dịch bị blocking; chưa có bầu coordinator mới hay cơ chế đồng thuận sao chép log.
- Không có retry nền. Khi cần, dùng khởi động lại hoặc lệnh `recover` để thực hiện lại việc gửi quyết định.
- Mỗi lần khởi động đọc toàn bộ WAL và coordinator gửi lại các quyết định đã có; chưa dùng checkpoint hoặc compaction cho log lớn.

## 9. Kết luận

Bộ mô phỏng thực hiện được hai pha của 2PC trên bốn socket server độc lập, ghi trạng thái bền vững và phục hồi dựa trên WAL. Kiểm thử tay cho thấy bốn node thống nhất quyết định cuối cho các giao dịch `101` đến `104`, bao gồm trường hợp có phiếu ABORT và hai thời điểm coordinator bị tắt.

Ba nguyên tắc thể hiện qua mô phỏng là: phiếu COMMIT chưa phải quyết định COMMIT; trạng thái phải được ghi bền vững trước khi gửi thông báo tương ứng; participant ở READY phải chờ quyết định đủ tin cậy thay vì tự kết luận từ timeout.
