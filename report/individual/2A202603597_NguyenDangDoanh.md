# Báo cáo cá nhân — Lab 19: Lakehouse và quản lý dữ liệu AI có phiên bản

## 1. Thông tin

- Họ và tên: Nguyễn Đăng Doanh
- MSSV: 2A202603597
- Lớp: L3-Track2

## 2. Tóm tắt cách làm

Toàn bộ code nằm trong `lab/src/template.py`; không sửa engine, raw-data hay test (`check_frozen.py` báo `FROZEN OK: 17/17`). Thêm 3 hàm phụ dùng chung: `_resolve_base_dir` (dùng warehouse được truyền vào hoặc tạo thư mục tạm), `_load_chunks` (đọc JSON và gắn `chunk_hash = SHA-256(text)`), `_text_of` (lấy text theo `chunk_id`).

- **M1:** nạp corpus v1 → `snap_v1`, ghi `run_manifest.json` ghim snapshot + model + dimension + prompt + index; cập nhật v2 bằng `replace_rows_by_key` → `snap_v2`; đọc lại manifest **từ đĩa** rồi time travel về snapshot đã ghim.
- **M2:** đọc bằng `DirectPathTableReader` (chỉ đọc metadata), thử ghi để bắt `PermissionError`, rồi ghi 1 chunk mới qua catalog.
- **M3:** ghi chunk thu hồi trong commit riêng để có file vật lý riêng, rồi quan sát 3 bước logical delete → expire → orphan cleanup.
- **M4:** re-embed theo khóa `(chunk_hash, model_id, dimension)`, giữ toàn bộ hàng cũ.
- **M5:** bảng phân vùng `bucket(4, depot_id)` + `truncate(2, region)`, mỗi bưu cục 1 data file.
- **S1:** bảng v2 → nâng v3 → logical delete sinh sidecar JSON mô phỏng deletion vector.

Giới hạn: engine là mô phỏng JSON/JSONL các khái niệm Iceberg v2/v3, không tạo bảng Iceberg/Puffin thật để DuckDB/Spark mở; embedder là test double bằng hash (vector không mang ngữ nghĩa), chỉ dùng để đếm số lần gọi.

## 3. Kết quả và bằng chứng

Code: [`../../lab/src/template.py`](../../lab/src/template.py). Log: [`pytest-core.txt`](../../lab/results/pytest-core.txt), [`pytest-edge.txt`](../../lab/results/pytest-edge.txt), [`pytest-stretch.txt`](../../lab/results/pytest-stretch.txt), manifest: [`run_manifest.json`](../../lab/results/run_manifest.json).

| Lệnh | Kết quả |
|---|---|
| `python lab/tools/check_frozen.py` | `FROZEN OK: 17/17 protected files match.` |
| `python lab/tools/test_lab.py lab/tests/autograder -q -m "not stretch"` | `8 passed, 2 deselected`, exit 0 |
| `python lab/tools/test_lab.py lab/tests/test_edge_cases.py lab/tests/test_frozen.py -q` | `20 passed`, exit 0 |
| `python lab/tools/test_lab.py lab/tests/autograder -m stretch -q` | `2 passed, 8 deselected`, exit 0 |

### M1 — Time Travel và Run Manifest

Kết quả chạy: `snap_v1 = 1001`, `snap_v2 = 1002`, `current_snapshot_after_time_travel = 1002`, `read_did_not_rollback = True`, 8 chunk hash ở snapshot cũ.

- Snapshot cũ (đọc theo `snapshot_id` trong manifest): *"…Phi dich vu COD ap dung la **1.5%** gia tri don hang…"*
- Latest: *"…Phi dich vu COD cap nhat thanh **2.0%** gia tri don hang…"*

Manifest lưu tại `lab/results/run_manifest.json` (tạo bằng lệnh trong student guide, sao chép nguyên trạng):
```json
{"run_id": "run-20261202-1610-001", "table": "logix.policy_chunks", "snapshot_id": 1001,
 "model_id": "Qwen3-Embedding-0.6B-LocalZeroKey", "dimension": 64,
 "prompt_version": "ops-assistant-v2.3", "index_version": "cosine-mrl64-v1"}
```
Giải thích: `read_rows(snapshot_id=...)` chỉ đọc manifest-list của snapshot cũ, không commit metadata mới, nên con trỏ `current-snapshot-id` vẫn là v2. Đây là khác biệt với `rollback_to_snapshot` (một commit thật đổi con trỏ). Nhờ manifest ghim cả model/dimension/prompt/index, có thể dựng lại chính xác đầu vào index của câu trả lời sai hôm trước. Test: `-k m1` 2/2 đạt.

### M2 — Direct Path và Catalog

Kết quả: `direct_read_count = 8`, `direct_write_blocked = True`, `catalog_count_after_write = 9`, `catalog_snapshot_advanced = True`.

Direct path chỉ biết một file metadata cố định nên đọc được nhưng không có cơ chế CAS để đổi con trỏ → `write_rows` ném `PermissionError`. Qua catalog, `append_rows` ghi data file + manifest mới, rồi `compare_and_swap` kiểm version và thay `catalog.json` bằng `os.replace` → snapshot tiến lên, đọc lại thấy 9 dòng. Test: `-k m2` 1/1 đạt.

### M3 — Delete-But-Still-There

| Bước | Latest có chunk? | Snapshot cũ đọc được? | File thu hồi còn trên đĩa? |
|---|---|---|---|
| Sau `logical_delete` | False | True (có `CHUNK-RECALL-01`) | True |
| Sau `expire_snapshots(keep_last=1)` | False | False (`KeyError`) | True |
| Sau `remove_orphan_files()` | False | False | **False** — đã xóa `data/part-….jsonl` |

Giải thích: delete chỉ tạo snapshot mới không tham chiếu dòng đó; snapshot cũ vẫn trỏ tới file. Expire bỏ snapshot cũ khỏi metadata nên API qua catalog không đọc được nữa, nhưng file vẫn nằm trên đĩa. Chỉ khi orphan cleanup quét các snapshot còn sống và thấy file không còn ai tham chiếu thì mới unlink. Với yêu cầu xóa pháp lý, phải chạy đủ cả 3 bước. Test: `-k m3` 2/2 đạt.

### M4 — Hash-Keyed Incremental Re-Embed

Kết quả: `initial = 8`, `incremental = 2`, `cutover_dim128 = 8`, `total_embedding_rows = 18`, `has_both_dim64_and_dim128 = True`.

- Lượt 1 (v1, 64d): 8 khóa mới → 8 lần gọi.
- Lượt 2 (v2, 64d): chỉ 2 chunk của POL-COD-01 đổi text → đổi hash → 2 lần gọi; 6 chunk còn lại trùng khóa nên tái sử dụng.
- Lượt 3 (v2, 128d): dimension nằm trong khóa nên cả 8 chunk là khóa mới → 8 lần gọi.
- Tổng 8 + 2 + 8 = 18 hàng; hàng 64d cũ được giữ (`output = list(existing_embeddings)`) để cutover song song. Test: `-k m4` 2/2 đạt.

### M5 — Partition Pruning

Kết quả: `total_files = 4`, `files_scanned = 1`, `files_pruned = 3`, `matched_chunk_ids = ['CHUNK-COD-01A', 'CHUNK-COD-01B']`.

Bucket (MD5 % 4) của từng bưu cục: HN-CG→1, HN-DD→0, SG-Q1→0, DN-HC→3. Khi lọc `depot_id='HN-CG'` (bucket 1) và `region` tiền tố `HN`: file SG-Q1 và DN-HC bị loại vì cả bucket lẫn prefix không khớp; file HN-DD khớp prefix `HN` nhưng bucket 0 ≠ 1 nên cũng bị loại. Chỉ đọc 1 file. Lưu ý bucket có thể va chạm (HN-DD và SG-Q1 cùng bucket 0), nên sau khi chọn file engine vẫn lọc lại theo giá trị thật ở từng dòng. Test: `-k m5` 1/1 đạt.

### Stretch S1: v2→v3 (+5)

Kết quả: `format_version_after_upgrade = 3`, snapshot v2 đọc được **8** dòng, snapshot v3 (sau xóa `CHUNK-SLA-04B`) **7** dòng, có file `puffin/dv-*.json`, mọi dòng có `_row_id`. Ở v3, xóa không viết lại data file mà ghi sidecar liệt kê `_row_id` bị xóa (mô phỏng deletion vector; không phải Puffin nhị phân chuẩn). Test stretch 2/2 đạt.

## 4. Quyết định kỹ thuật

**Đưa `dimension` (và `model_id`) vào khóa embedding và giữ hàng cũ.** Đầu vào là chunk + danh sách embedding hiện có; đầu ra là danh sách cũ cộng các hàng mới. Nếu chỉ dùng `chunk_hash` làm khóa thì khi chuyển 64d→128d sẽ không gọi lại embedder (sai: vector 64d không dùng được cho index 128d). Nếu ghi đè thay vì giữ hàng cũ thì index 64d đang phục vụ sẽ mất vector trong lúc chuyển. Đánh đổi: tốn gấp đôi dung lượng vector trong thời gian cutover; production cần bước dọn các hàng 64d sau khi index 128d đã được xác nhận. Trong lab, "vector store" chỉ là list Python; production dùng bảng có khóa tổng hợp/upsert.

**Mỗi milestone dùng warehouse riêng** (`_resolve_base_dir`): tránh trạng thái giữa các drill ảnh hưởng nhau, và khớp cách test truyền `tmp_path`.

## 5. Khó khăn và cách xử lý

- `python3 -m venv` lỗi vì máy thiếu `ensurepip` (gói `python3.14-venv`), đồng thời numpy 2.0.2 không có wheel cho Python 3.14. Xử lý: tạo venv Python 3.12 bằng `uv venv --python 3.12 .venv` rồi `uv pip install -r lab/config/requirements.txt`. Kiểm tra lại bằng smoke run và cả ba bộ test.


