# Chương 12 / Bài giảng 12 (Lecture 12): Distributed File System (NFS / HDFS Protocol) Simulator over TCP Sockets

## (A) THÔNG TIN TRƯỜNG, HỌC PHẦN VÀ SINH VIÊN

| Hạng mục | Thông tin chi tiết |
| :--- | :--- |
| **Trường / Học viện** | Học viện Công nghệ Bưu chính Viễn thông - Phân viện Thành phố Hồ Chí Minh (PTITHCM) |
| **Khoa** | Khoa Công nghệ Thông tin 2 |
| **Môn học phần** | `INT1405` - Hệ thống Phân tán (*Distributed Systems*) |
| **Giảng viên hướng dẫn** | Thầy Lê Hà Thanh (`lehathanh@ptithcm.edu.vn`) |
| **Mã sinh viên** | `N23DCCN024` |
| **Họ và tên** | **Trần Lê Quang Hữu** |
| **Email trường cấp** | `n23dccn024@student.ptithcm.edu.vn` |

---

## (B) MÔ TẢ BÀI TẬP, HƯỚNG DẪN CÀI ĐẶT - THỰC THI VÀ HÌNH ẢNH MINH CHỨNG

### 1. Thông tin & Mô tả bài tập
- **Thuộc chương / bài giảng:** **Chương 12 / Bài giảng 12 (Lecture 12)**
- **Phân nhóm bài tập:** Group 1 - Attendance Labs (Bài tập tính điểm chuyên cần)
- **Tên bài tập:** **Distributed File System (NFS / HDFS Protocol) Simulator over TCP Sockets**
- **Mô tả yêu cầu kỹ thuật cốt lõi:**
  Xây dựng 1 tiến trình **Socket Server (VFS / Metadata & Block Manager)** và **3 tiến trình Client (`CLIENT_1..3`)** giao tiếp qua **TCP Sockets**: (1) Cấp phát **NFS Opaque File Handle** (`0x8F92A1`) kèm bộ đếm thế hệ `generation` phát hiện `ESTALE` và bảng tra cứu đường dẫn VFS; (2) Bộ nhớ đệm phía Client theo mô hình nhất quán **Close-to-Open** kết hợp kiểm định thuộc tính `mtime` khi hết hạn `TTL`; (3) Cắt tệp thành các khối dữ liệu **HDFS Chunk** nhân bản $2\times$ trên các thư mục `DataNode_1..3`, kiểm tra toàn vẹn SHA-256 và tự động **re-replication** khôi phục hệ số nhân bản $2\times$ khi `DataNode_2` gặp sự cố.

#### Thang điểm đánh giá theo chuẩn của Giảng viên (Grading Rubric - 100%):
| Tiêu chí đánh giá | Trọng số | Nội dung kiểm chứng đạt được |
| :--- | :---: | :--- |
| **NFS File Handle & RPC VFS Lookup Implementation** | `30%` | Sinh Opaque File Handle (`Volume | Inode` + `generation`) và bảng tra cứu VFS qua TCP RPC. |
| **Close-to-Open Caching & TTL Attribute Validation** | `30%` | Lưu đệm tại Client, xả dirty buffer khi `close()`, kiểm định `mtime` khi `open()` và khi hết hạn `TTL`. |
| **HDFS Chunk Slicing & Replication Recovery** | `25%` | Nhân bản khối $2\times$ trên các thư mục DataNode vật lý và tự động nhân bản lại khi DataNode bị sập. |
| **Code Quality, Documentation & Design Report** | `15%` | Kiến trúc TCP Socket sạch, bổ sung mô phỏng Coda Disconnected ASR, 13/13 unit tests và báo cáo chi tiết. |

---

### 2. Danh mục Mã nguồn, Dữ liệu mẫu & Báo cáo trong thư mục
| Tệp / Thư mục | Vai trò & Nội dung |
| :--- | :--- |
| `dfs_simulator.py` | TCP Socket VFS/HDFS Server, 3 `DFSClient` (Close-to-Open TTL), `BlockManager` (2x chunks) và `CodaVenusClient`. |
| `test_dfs.py` | 13 ca kiểm thử tự động qua TCP Sockets cho NFS Handle, Close-to-Open, HDFS Re-replication và Coda ASR. |
| `report.md` | Báo cáo thiết kế kiến trúc NFS/AFS/Coda/HDFS và lời giải chi tiết bài tập Slide 36–37. |
| `screenshots/execution_result.png` | Ảnh chụp màn hình minh chứng chương trình và bộ kiểm thử đã chạy thành công. |

---

### 3. Hướng dẫn Cài đặt và Thực thi (Chạy) Chương trình

#### Yêu cầu môi trường:
- **Ngôn ngữ:** Python `3.10+` (đã kiểm thử thực tế trên **Python 3.13**).
- **Thư viện:** Chỉ sử dụng **100% thư viện chuẩn của Python** (*Python Standard Library*), **không** cần cài đặt bất kỳ gói `pip` bên ngoài nào để chạy chương trình và bộ test.

#### Các bước cài đặt & chạy chương trình:
1. **Clone kho mã nguồn từ Git:**
   ```bash
   git clone https://github.com/codebangcontim/INT1405-Chuong12-DFS-Simulator.git
   cd INT1405-Chuong12-DFS-Simulator
   ```
2. **Thực thi chương trình mô phỏng & kiểm thử tự động:**
   ```powershell
   # Chạy mô phỏng giao thức NFS (Close-to-Open/TTL) & HDFS (2x Chunk Replication) qua TCP Sockets
   python dfs_simulator.py

   # Chạy 13 ca kiểm thử tự động
   python -m unittest test_dfs.py

   # Giải bài tập định lượng Slide 36 (NFS vs AFS RTT & HDFS 1TB Sizing)
   python dfs_simulator.py --math
   ```

---

### 4. Hình ảnh Chụp màn hình Minh chứng Chương trình Đã Chạy

![Ảnh chụp màn hình kết quả chạy chương trình Chương 12 / Bài giảng 12 (Lecture 12)](./screenshots/execution_result.png)

---

> Xem thêm phân tích lý thuyết chuyên sâu, sơ đồ kiến trúc và lời giải các câu hỏi ôn tập cuối bài giảng tại tệp [report.md](./report.md).
