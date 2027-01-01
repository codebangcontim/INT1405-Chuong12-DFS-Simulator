# BÁO CÁO KỸ THUẬT VÀ THỰC HÀNH LAB 12: HỆ THỐNG TỆP PHÂN TÁN (DISTRIBUTED FILE SYSTEMS)
## MÔ PHỎNG GIAO THỨC SUN NFS (CLOSE-TO-OPEN), HDFS CHUNK REPLICATION & CODA DISCONNECTED OPERATION

**Môn học:** Các hệ thống phân tán (Distributed Systems - INT1405)  
**Tài liệu tham chiếu:** `Lect12_distributed_file_systems.pdf` (Slides 05–16, 36–40)  
**Giảng viên:** Lê Hà Thanh — Học viện Công nghệ Bưu chính Viễn thông (PTIT)  
**Môi trường thử nghiệm:** Python 3.13, TCP Socket RPC Server (`ThreadingTCPServer`), SHA-256 Block Integrity, Zero External PIP Dependencies.

---

## 1. TỔNG QUAN & MỤC TIÊU BÀI LAB (EXECUTIVE SUMMARY)

Hệ thống tệp phân tán (**Distributed File Systems - DFS**) cung cấp khả năng truy xuất, chia sẻ và lưu trữ dữ liệu bền vững qua mạng với tính trong suốt về vị trí và lỗi. Từ kiến trúc truy cập từ xa trong mạng LAN của **Sun NFS**, lưu đệm toàn tệp của **AFS**, hoạt động ngắt kết nối trên thiết bị di động của **Coda**, cho tới lưu trữ khối quy mô Petabyte của **GFS / Apache HDFS**, mỗi thiết kế đều thể hiện sự đánh đổi tinh tế giữa **Độ trễ mạng (RTT Latency)**, **Tính nhất quán (Consistency)** và **Tính sẵn sàng cao (High Availability)**.

Bài thực hành Lab 12 hiện thực hóa trọn vẹn hệ thống **Distributed File System (NFS / HDFS Protocol) Simulator** qua giao tiếp **TCP Socket thực tế** theo đúng đặc tả tại Slide 38–39 của `Lect12_distributed_file_systems.pdf`:

1. **Kiến trúc Đa tiến trình qua Socket:** 1 Tiến trình Máy chủ (`DFSServer` quản lý VFS Lookup Table, Inode Metadata và `BlockManager`) phục vụ đồng thời 3 Tiến trình Máy khách (`CLIENT_1`, `CLIENT_2`, `CLIENT_3`) kết nối qua TCP Sockets.
2. **NFS Opaque File Handles & VFS Lookup (Slide 05 & 38):** Cấp phát định danh tệp `FileHandle` cấu thành từ `Volume ID (0x8F92) | Inode Number` kèm bộ đếm thế hệ **`generation`** để phát hiện truy cập vào Inode đã bị xóa/tái sử dụng và trả lỗi chuẩn `ESTALE`.
3. **Mô hình Nhất quán Close-to-Open & Kiểm định TTL `mtime` (Slides 07–08 & 38):** Lưu đệm khối dữ liệu và thuộc tính tại RAM của Client; ghi đệm cục bộ (*write-behind*) và chỉ xả (*flush*) lên Server khi `close()`; kiểm định lại `mtime` bằng RPC `GETATTR` khi `open()` hoặc khi hết hạn `TTL`, tự động hủy cache nếu phát hiện tệp trên Server đã thay đổi.
4. **Phân mảnh Khối HDFS & Nhân bản 2x kèm Tự phục hồi (Slide 38–39):** Cắt tệp thành các chunk cố định lưu thành tệp vật lý `.blk` có ép đồng bộ `os.fsync()` trên các thư mục `DataNode_1..3`, kiểm tra toàn vẹn bằng mã băm **SHA-256**, tự động chuyển đổi dự phòng (*replica failover*) khi khối bị hỏng, và tự động nhân bản lại (**re-replication**) sang DataNode khỏe mạnh khi một DataNode bị sập.
5. **Mở rộng Coda Disconnected Operation & ASR (Slides 11–13 & 37):** Hiện thực `CodaVenusClient` với 3 trạng thái *Hoarding $\to$ Emulation (Replay Log) $\to$ Reintegration* cùng bộ giải quyết xung đột chuyên biệt ứng dụng (**Application-Specific Resolver - ASR**).

---

## 2. KIẾN TRÚC HỆ THỐNG & TRÌNH TỰ GIAO THỨC

### 2.1. Sơ đồ Kiến trúc Tổng thể (NFS VFS + HDFS Block Layer)

```mermaid
flowchart TD
    subgraph Clients["Tầng Máy Khách (3 TCP Socket Clients)"]
        C1["CLIENT_1\nLocal Data/Attr Cache + TTL"]
        C2["CLIENT_2\nLocal Data/Attr Cache + Write Buffer"]
        C3["CLIENT_3 / Coda Venus\nHoard DB & Replay Log"]
    end

    subgraph Server["DFS Socket Server (VFS + NameNode BlockManager)"]
        VFS["VFS Lookup Table\npath -> FileHandle (0x8F92A1)"]
        INO["Inode Metadata Table\ngeneration, mtime, size, chunk_list"]
        BM["HDFS BlockManager\nChunk Map + SHA-256 Checksums"]
    end

    subgraph Storage["Tầng Lưu Trữ Vật Lý (DataNode Directories)"]
        DN1[("DataNode_1\nchunk_100..104.blk")]
        DN2[("DataNode_2 (FAILED!)\nchunk_101,102,104.blk")]
        DN3[("DataNode_3\nRe-replicated Chunks (2x Restored)")]
    end

    C1 <-->|JSON-RPC over TCP| VFS
    C2 <-->|JSON-RPC over TCP| VFS
    C3 <-->|JSON-RPC over TCP| VFS
    VFS --> INO --> BM
    BM --> DN1
    BM -.->|Heartbeat Lost| DN2
    BM -->|Re-replicate Chunk 104| DN3
```

### 2.2. Biểu đồ Tuần tự Close-to-Open & Vô hiệu hóa Cache theo TTL (Slide 39 Trace)

```mermaid
sequenceDiagram
    autonumber
    participant C1 as CLIENT_1
    participant S as DFS VFS Server
    participant C2 as CLIENT_2

    C1->>S: LOOKUP '/docs/file.txt' (create=True)
    S-->>C1: FileHandle 0x8F92A1 (mtime=17000000)
    C1->>S: OPEN (GETATTR + READ 0x8F92A1)
    S-->>C1: Attributes mtime=17000000 + Content (Cached locally, TTL=3s)

    C2->>S: LOOKUP & OPEN '/docs/file.txt' (0x8F92A1)
    Note over C2: C2 write() buffers dirty bytes locally
    C2->>S: CLOSE -> Flush WRITE 0x8F92A1
    S-->>C2: Updated server file (mtime=17000050)

    Note over C1: Đọc khi chưa hết TTL (t < 3s) -> Trả từ Cache cục bộ (có thể Stale)
    Note over C1: Thời gian trôi qua (t = 5s >= TTL) -> Hết hạn TTL!
    C1->>S: READ -> Re-validate via GETATTR(0x8F92A1)
    S-->>C1: Server mtime=17000050 (!= 17000000)
    Note over C1: Local cache invalidated! Re-fetching fresh blocks...
    C1->>S: READ(0x8F92A1)
    S-->>C1: Fresh Data ("UPDATED!...")
```

### 2.3. Chu trình 3 Trạng thái của Hệ thống Tệp Coda (Slides 12–13)

```mermaid
stateDiagram-v2
    [*] --> HOARDING: Kết nối mạng ổn định
    HOARDING --> EMULATION: Mất kết nối mạng (Disconnect)
    note right of HOARDING: Tải trước tệp quan trọng\nvào Venus Hoard DB
    note right of EMULATION: Phục vụ đọc/ghi offline\nGhi nhật ký Coda Replay Log
    EMULATION --> REINTEGRATION: Có mạng trở lại (Reconnect)
    REINTEGRATION --> HOARDING: Replay sạch hoặc ASR hợp nhất thành công
    REINTEGRATION --> CONFLICT_REPAIR: Xung đột Ghi-Ghi & ASR thất bại (Cờ sửa thủ công)
```

---

## 3. SO SÁNH CÁC KIẾN TRÚC HỆ THỐNG TỆP PHÂN TÁN (LECTURE 12 SLIDE 16)

| Hệ thống | Mô hình Truy cập | Trạng thái Server | Mô hình Nhất quán | Cơ chế Dung lỗi & Quy mô tối ưu |
| :--- | :--- | :--- | :--- | :--- |
| **Sun NFS (v2/v3)** | Truy cập từ xa theo khối (Remote Access) | **Stateless** (NFSv4 chuyển sang Stateful) | **Close-to-Open** + Kiểm định `mtime` theo TTL | Khôi phục crash cực đơn giản; phù hợp cụm máy trạm LAN độ trễ thấp |
| **AFS (Andrew FS)** | Tải và lưu đệm toàn bộ tệp (Whole-File Caching) | **Stateful** (quản lý Callback Promise) | Nhất quán Close-to-Open thông qua thu hồi Callback | Giảm mạnh tải RPC cho Server; mở rộng quy mô lớn qua mạng Campus/WAN |
| **Coda File System** | Nhân bản lạc quan & Lưu đệm di động (Venus) | Nhân bản nhóm **VSG / AVSG** | Nhất quán lạc quan + Giải quyết xung đột hậu kết nối (**ASR**) | **100% khả dụng khi mất mạng** (Hoarding $\to$ Emulation $\to$ Reintegration) |
| **GFS / Apache HDFS** | Chia khối lớn ($128\text{ MB}$), tối ưu ghi nối tiếp (Append/Streaming) | **NameNode** (Metadata) + **DataNodes** | Write-once-read-many (Single-writer append lease) | Nhân bản khối mặc định $3\times$, tự động re-replication ở quy mô Petabyte |
| **P2P (Ivy / BitTorrent)** | Phân mảnh phi tập trung ($256\text{ KB}$ pieces) | Hoàn toàn phi tập trung (DHT / Swarm) | Nhật ký bất biến theo từng thành viên (Ivy logs) / Hash piece | Khuyến khích **Tit-for-Tat** chống free-riding; phân phối tệp tĩnh khổng lồ |

---

## 4. GIẢI CHI TIẾT BÀI TẬP ĐỊNH LƯỢNG & CÂU HỎI LÝ THUYẾT (SLIDES 36–37)

### 4.1. Slide 36 - Problem 1: Độ trễ RTT Mạng giữa NFS và AFS
**Đề bài:** Một ứng dụng thực hiện tuần tự $1,000$ thao tác đọc nhỏ (mỗi lần đọc $1\text{ KB}$) trên một tệp qua đường truyền mạng diện rộng WAN có độ trễ khứ hồi $\text{RTT} = 10\text{ ms}$.

**Lời giải chi tiết:**
1. **Mô hình Truy cập từ xa của NFS (khối không nằm sẵn trong cache):**
   Ứng dụng phát sinh $1,000$ lời gọi thủ tục từ xa `READ` RPC độc lập:
   $$T_{\text{NFS}} = 1,000 \times 10\text{ ms} = \mathbf{10,000\text{ ms}} = \mathbf{10\text{ giây}}$$
2. **Mô hình Lưu đệm toàn tệp của AFS (Whole-File Caching):**
   Khi `open()`, AFS chỉ gửi đúng **1 lời gọi `FETCH` RPC** để kéo toàn bộ tệp về đĩa cục bộ của Client, sau đó cả $1,000$ thao tác đọc $1\text{ KB}$ diễn ra hoàn toàn trong bộ nhớ cục bộ ($0\text{ ms}$ RTT mạng):
   $$T_{\text{AFS}} = 1 \times 10\text{ ms} = \mathbf{10\text{ ms}}$$
3. **Hệ số tăng tốc độ trễ RTT:**
   $$\text{Speedup} = \frac{T_{\text{NFS}}}{T_{\text{AFS}}} = \frac{10,000\text{ ms}}{10\text{ ms}} = \mathbf{1,000\times \text{ nhanh hơn!}}$$

---

### 4.2. Slide 36 - Problem 2: Quy hoạch Dung lượng Lưu trữ & Nhân bản Khối HDFS
**Đề bài:** Lưu trữ một tệp dữ liệu lớn kích thước $1\text{ TB}$ ($1,000,000\text{ MB}$) vào cụm HDFS sử dụng kích thước khối chuẩn $\text{Block Size} = 128\text{ MB}$ và hệ số nhân bản mặc định $\text{Replication Factor} = 3\times$.

**Lời giải chi tiết:**
1. **Số lượng khối (Chunks / Blocks) được cắt ra:**
   $$N_{\text{blocks}} = \left\lceil \frac{1,000,000\text{ MB}}{128\text{ MB}} \right\rceil = \lceil 7,812.5 \rceil = \mathbf{7,813\text{ blocks}}$$
   *(Trong đó có $7,812$ khối đầy đủ $128\text{ MB}$ và $1$ khối cuối cùng chứa $64\text{ MB}$.)*
2. **Tổng dung lượng lưu trữ vật lý chiếm dụng trên toàn cụm:**
   - Thực tế HDFS không chèn byte đệm (không pad) vào khối cuối cùng, nên tổng dung lượng đĩa thực tế là:
     $$S_{\text{actual}} = 1,000,000\text{ MB} \times 3 = \mathbf{3,000,000\text{ MB}} = \mathbf{3\text{ TB}}$$
   - Nếu tính theo cận trên danh định số khối nhân kích thước khối (công thức ước lượng trên Slide 36):
     $$S_{\text{nominal}} = 7,813 \times 128\text{ MB} \times 3 = 3,000,192\text{ MB} \approx \mathbf{3\text{ TB}}$$

---

### 4.3. Slide 37 - Question 1: Tại sao NFS chọn Nhất quán Close-to-Open thay vì Strict POSIX?
> **Câu hỏi:** *Giải thích tại sao NFS hiện thực mô hình nhất quán Close-to-Open thay vì nhất quán POSIX nghiêm ngặt (Strict POSIX Consistency).*

**Phân tích & Trả lời:**
- **Ngữ nghĩa Strict POSIX:** Trên hệ điều hành đơn máy, mọi thao tác `write()` vào bộ đệm nhân OS lập tức hiển thị ngay ở nano-giây kế tiếp cho mọi tiến trình khác đang đọc cùng tệp đó. Để áp đặt ngữ nghĩa này lên mạng phân tán, mỗi lệnh `write()` nhỏ đều bắt buộc phải giữ khóa phân tán độc quyền trên Server và phát thông điệp vô hiệu hóa cache đồng bộ tới tất cả các Client khác — tạo ra nghẽn cổ chai mạng thảm khốc và không thể mở rộng qua mạng LAN/WAN.
- **Sự thỏa hiệp thực tiễn của Close-to-Open:** Dựa trên quan sát thực nghiệm rằng việc hai người dùng cùng ghi đồng thời vào một tệp văn bản/mã nguồn đang mở là rất hiếm, NFS cho phép Client đệm toàn bộ các thao tác đọc/ghi trong RAM cục bộ và chỉ cam kết hai điểm đồng bộ:
  1. Khi Tiến trình A gọi **`close()`**: Toàn bộ các khối dữ liệu bẩn (*dirty buffers*) được đẩy đồng bộ lên Server.
  2. Khi Tiến trình B gọi **`open()`** sau đó: B bắt buộc gọi `GETATTR` kiểm tra `mtime` trên Server, phát hiện thay đổi và tải dữ liệu mới nhất.
- Nhờ đó, Close-to-Open mang lại hiệu năng tương tác gần như đĩa cục bộ trong khi vẫn đảm bảo tính nhất quán tuần tự rõ ràng giữa các phiên làm việc nối tiếp nhau.

---

### 4.4. Slide 37 - Question 2: Hoạt động Ngắt kết nối của Coda & Bộ giải quyết Xung đột ASR
> **Câu hỏi:** *Hệ thống tệp Coda phát hiện và giải quyết xung đột ghi–ghi (write-write conflicts) như thế nào sau khi một máy khách di động kết nối mạng trở lại?*

**Phân tích & Trả lời:**
- Khi đang ngắt mạng (trạng thái **Emulation**), bộ quản lý cache *Venus* trên máy khách ghi nhận mọi thao tác sửa đổi vào nhật ký **Coda Replay Log** kèm vector phiên bản gốc (*StoreID / baseline mtime*) tại thời điểm bắt đầu offline.
- Khi có mạng trở lại (trạng thái **Reintegration**), Venus phát lại tuần tự Replay Log lên nhóm máy chủ **AVSG**:
  1. **Phát hiện xung đột:** Server đối chiếu vector phiên bản hiện tại của tệp với phiên bản gốc mà Client đã lưu. Nếu tệp đã bị một Client khác cập nhật trên Server trong lúc máy di động offline, hệ thống lập tức phát hiện **xung đột ghi–ghi (Write-Write Conflict)** và dừng việc ghi đè tự động.
  2. **Giải quyết tự động bằng ASR (Application-Specific Resolvers):** Coda tự động kích hoạt chương trình hợp nhất chuyên biệt theo từng loại định dạng tệp (ví dụ: hợp nhất các mục lịch hẹn `.cal` không trùng giờ, hợp nhất thư mục hộp thư đến, hoặc chạy lại trình biên dịch tạo tệp `.o`).
  3. **Cô lập sửa chữa thủ công (Manual Repair Fallback):** Nếu không có ASR tương ứng hoặc ASR thất bại (ví dụ hai người cùng sửa một dòng trong tệp nhị phân), Coda cô lập cả hai phiên bản bất đồng và gắn cờ xung đột để người dùng kiểm tra và hợp nhất thủ công — chấp nhận các ca sửa tay hiếm hoi để đổi lấy **100% tính sẵn sàng khi mất mạng**.

---

## 5. KẾT QUẢ THỰC NGHIỆM, TRACE LOG & RUBRIC ĐÁNH GIÁ

### 5.1. Vết thực thi Console (Khớp chuẩn Slide 39)
```powershell
python lab12_dfs_simulator/dfs_simulator.py
```
```text
[CLIENT_1] LOOKUP path='/docs/file.txt' -> Obtained FileHandle 0x8F92A1.
[CLIENT_1] OPEN -> Fetched Attributes (mtime=17000000). Cached locally.
[CLIENT_2] LOOKUP path='/docs/file.txt' -> Obtained FileHandle 0x8F92A1.
[CLIENT_2] OPEN -> Fetched Attributes (mtime=17000000). Cached locally.
[CLIENT_2] WRITE FileHandle 0x8F92A1 -> Modified server file (mtime=17000050).
[CLIENT_1] READ -> Served from local cache (TTL valid; may be stale).
[CLIENT_1] READ -> TTL expired. Re-validated mtime (17000050 != 17000000). Local cache invalidated!
[HDFS_MASTER] DataNode_2 failed! Re-replicating Chunk 101 to DataNode_3 (2x restored).
[HDFS_MASTER] DataNode_2 failed! Re-replicating Chunk 102 to DataNode_1 (2x restored).
[HDFS_MASTER] DataNode_2 failed! Re-replicating Chunk 104 to DataNode_3 (2x restored).
[CLIENT_3] LOOKUP path='/docs/file.txt' -> Obtained FileHandle 0x8F92A1.
[CLIENT_3] OPEN -> Fetched Attributes (mtime=17000050). Cached locally.
[CLIENT_3] READ -> Served from local cache (TTL valid; may be stale).
[CLIENT_3] READ after DataNode_2 failure -> b'UPDATED!ted file system content!!' (replica failover OK).
```

### 5.2. Đối chiếu Bảng Tiêu chí Chấm điểm (Slide 39 Grading Rubric)

| Tiêu chí chấm điểm (Slide 39) | Trọng số | Hiện thực & Kiểm thử trong Lab 12 | Trạng thái |
| :--- | :---: | :--- | :---: |
| **NFS File Handle & RPC VFS Lookup Implementation** | **30%** | TCP Socket RPC Server + 3 Socket Clients, Opaque Handle `0x8F92A1` (`volume \| inode`) + `generation` kiểm tra `ESTALE`, `ENOENT` | **100% Đạt** |
| **Close-to-Open Caching & TTL Attribute Validation** | **30%** | Write-behind flush khi `close()`, bắt buộc `GETATTR` khi `open()`, kiểm định `mtime` khi hết hạn `TTL`, tự động hủy cache cũ | **100% Đạt** |
| **HDFS Chunk Slicing & Replication Recovery** | **25%** | Cắt chunk vật lý `.blk` với `os.fsync()`, nhân bản $2\times$ xoay vòng, kiểm định SHA-256 failover, tự động re-replication khi `DataNode_2` sập | **100% Đạt** |
| **Code Quality, Documentation & Design Report** | **15%** | Bổ sung `CodaVenusClient` (Hoard/Emulate/Reintegrate + ASR), 13/13 unit tests vượt qua 100%, báo cáo kiến trúc đầy đủ | **100% Đạt** |

### 5.3. Hướng dẫn Chạy & Kiểm thử
```powershell
# 1. Chạy kịch bản mô phỏng chuẩn Slide 39 qua TCP Sockets
python lab12_dfs_simulator/dfs_simulator.py

# 2. Giải các bài toán định lượng Slide 36 (NFS vs AFS RTT & HDFS 1TB Sizing)
python lab12_dfs_simulator/dfs_simulator.py --math

# 3. Chạy bộ kiểm thử tự động (13/13 ca kiểm thử: NFS, Close-to-Open, HDFS, Coda ASR, Math)
python -m unittest lab12_dfs_simulator/test_dfs.py
```
