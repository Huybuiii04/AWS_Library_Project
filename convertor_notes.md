# Ghi chú: Quá trình Convert OpenDrive → Apollo (`convertor.py`)

## Tổng quan luồng xử lý

```
OpenDrive (.xodr)                      Apollo (.bin/.txt)
─────────────────                      ─────────────────
Road                    →              Road + Section
  LaneSection           →                Lane (x nhiều)
    Lane                →                  boundary, center, width, speed
  Signals               →              Signal + StopLine + Overlap
Junction                →              Junction (polygon)
```

### Thứ tự gọi trong `convert()`
```python
convert_header()
convert_roads()       # phải trước convert_junctions vì cần road object
convert_junctions()
# nếu không có output_file → hiển thị map (view mode)
```

---

## Hàm helper (dùng chung)

### `to_pb_lane_type(open_drive_type)`
Map kiểu làn từ OpenDRIVE string → Apollo enum:

| OpenDRIVE | Apollo |
|---|---|
| `"driving"` | `CITY_DRIVING` |
| `"biking"` | `BIKING` |
| `"sidewalk"` | `SIDEWALK` |
| `"parking"` | `PARKING` |
| `"shoulder"` | `SHOULDER` |
| còn lại (`border`, `stop`, `restricted`, `curb`...) | `NONE` (không hỗ trợ) |

### `to_pb_boundary_type(opendrive_boundary_type)`
Map loại vạch kẻ đường từ `(type, color)` → Apollo enum:

| type | color | Apollo |
|---|---|---|
| `solid solid` | `yellow` | `DOUBLE_YELLOW` |
| `broken` | `yellow` | `DOTTED_YELLOW` |
| `broken` | `white` | `DOTTED_WHITE` |
| `solid` | `yellow` | `SOLID_YELLOW` |
| `solid` | `white` | `SOLID_WHITE` |
| `curb` | bất kỳ | `CURB` |
| còn lại | | `UNKNOWN` |

---

## `convert_header()`
Copy thông tin meta của map:
```
xodr.header.version        → pb.header.version
xodr.header.date           → pb.header.date
xodr.header.west/east      → pb.header.left/right
xodr.header.north/south    → pb.header.top/bottom
xodr.header.geo_reference  → gọi convert_proj_txt()
```

### `convert_proj_txt(proj_txt)` (được gọi bởi convert_header)
Xử lý hệ tọa độ chiếu:
- Nếu đã là `+proj=utm` → copy trực tiếp vào `pb.header.projection.proj`
- Nếu là `+proj=tmerc` (lat/lon) → gọi `latlon2projected()` để tính `origin_x, origin_y` và `zone_id` UTM
- Nếu không có → mặc định UTM zone 0

> `origin_x, origin_y` dùng để **dịch chuyển tất cả tọa độ** về gốc cục bộ trong `add_origin_to_reference_line()`.

---

## `convert_roads()`
Vòng lặp chính xử lý từng road:
```
1. tạo pb_road, gán id, junction_id, type (CITY_ROAD)
2. generate_reference_line()       # sample geometry → danh sách Point3d
3. add_offset_to_reference_line()  # áp dụng laneOffset (dịch ngang reference line)
4. add_origin_to_reference_line()  # trừ origin_x/y → tọa độ cục bộ
5. draw_line(reference_line)       # vẽ để hiển thị trực quan
6. process_lanes()                 # tính left/right/center boundary của từng lane
7. convert_lane()                  # tạo pb_lane cho từng lane
8. convert_signal()                # tạo tín hiệu đèn giao thông
```

---

## `convert_lane(xodr_road, pb_road)`
Duyệt qua từng `LaneSection` của road, tạo `RoadSection` Apollo:
```
for idx, lane_section in enumerate(lane_sections):
    pb_road_section.id = idx
    add_road_section_boundary()    # biên ngoài cùng trái/phải của section
    for lane in left:  create_lane()
    for lane in right: create_lane()  # lưu pb_last_section → dùng cho signal
```
Trả về `pb_last_section` = danh sách lane của **section cuối cùng** (dùng vẽ stop line).

### `add_road_section_boundary(pb_road_section, lane_section)`
Lấy boundary ngoài cùng của lane_section:
- `leftmost_boundary` → `LEFT_BOUNDARY` edge
- `rightmost_boundary` → `RIGHT_BOUNDARY` edge

---

## `create_lane(xodr_road, lane_section, idx, lane)`
Tạo 1 Apollo Lane từ 1 OpenDRIVE Lane, gọi lần lượt 5 hàm:

### 1. `add_basic_info()`
```
id  = "road_{road_id}_lane_{section_idx}_{lane_id}"
       ví dụ: "road_5_lane_0_-1"
type      = to_pb_lane_type()
length    = lane.length  (tính từ center_line)
speed_limit: ưu tiên lane.speed → road.speed → 33.3 m/s (120km/h)
direction = FORWARD (luôn luôn, không dùng BACKWARD)
```

### 2. `add_lane_boundary()`
Copy 3 đường từ OpenDRIVE → Apollo:
```
lane.left_boundary  → pb_lane.left_boundary  + boundary_type (vạch kẻ)
lane.center_line    → pb_lane.central_curve
lane.right_boundary → pb_lane.right_boundary + boundary_type (vạch kẻ)
```
- Nếu `enable_z_axis=True` → copy cả `z`
- Ngược lại chỉ copy `x, y`

### 3. `add_lane_sample()`
Tại mỗi điểm trên `center_line`, tính độ rộng bằng đa thức cubic `a + b·ds + c·ds² + d·ds³`:
```
left_sample.width  = lane_width / 2
right_sample.width = lane_width / 2
```
**Đặc biệt** — lane trái (`id > 0`) **đảo giá trị s** vì đi ngược chiều reference line:
```python
if cur_lane_id > 0:
    sample.s = total_s - point3d.s   # đảo ngược
else:
    sample.s = point3d.s             # giữ nguyên
```

### 4. `add_lane_neighbors()`
Gán id các lane kề:
```
left_neighbor_forward_lane_id  → lane cùng chiều bên trái
right_neighbor_forward_lane_id → lane cùng chiều bên phải
left_neighbor_reverse_lane_id  → lane ngược chiều (đường đối diện)
```
Id tổng hợp theo format: `"road_{road_id}_lane_{section_idx}_{lane_id}"`

### 5. `add_lane_relationships()` + `add_junction_relationships()`
Xem phần chi tiết bên dưới.

---

## `add_lane_relationships()` — Kết nối lane

### External (kết nối giữa các road khác nhau)
```
idx == 0 (section đầu) → xem predecessor road:
  contact_point == "start" → section_id = 0
  contact_point == "end"   → section_id = (section cuối của road kia)

  lane_id < 0 → predecessor_id = road kia  (bình thường)
  lane_id > 0 → successor_id   = road kia  (đảo vì ngược chiều)

idx == cur_n-1 (section cuối) → xem successor road:
  (logic tương tự, nhưng predecessor ↔ successor đảo)
```

### Internal (kết nối giữa các section trong cùng road)
```
idx > 0       → kết nối với section idx-1 (qua lane.link.predecessor)
idx < cur_n-1 → kết nối với section idx+1 (qua lane.link.successor)
  lane_id < 0: predecessor/successor bình thường
  lane_id > 0: đảo predecessor ↔ successor
```

### Lý do đảo predecessor/successor với lane trái
OpenDRIVE: lane bên phải (id âm) đi **cùng chiều** reference line, lane bên trái (id dương) đi **ngược chiều**.  
Apollo: tất cả lane đều `FORWARD` → phải đảo để predecessor/successor theo đúng chiều xe chạy:

```
reference line: s tăng từ trái → phải

Lane -1 (phải): xe chạy → (cùng chiều)
  đầu road (s=0) = điểm bắt đầu = predecessor
  cuối road      = điểm kết thúc = successor

Lane +1 (trái): xe chạy ← (ngược chiều)
  đầu road (s=0) = điểm kết thúc = successor
  cuối road      = điểm bắt đầu  = predecessor
```

---

## `add_junction_relationships()` — Kết nối qua ngã tư
Apollo xử lý junction khác road thường vì dùng `Connection` object:

```
Nếu road nằm ở section đầu (idx==0) và có predecessor_junction:
  incoming_road:
    duyệt junction.connections
    → tìm connection có incoming_road == road_id này
    → lấy lane_link (from_id → to_id)
    → gán successor_id = connecting_road's lane

  outcoming_road:
    gọi outcoming_road_relationships()
    → tìm road từ junction đi ra
    → duyệt lane của road đó, khớp link_id
    → gán predecessor_id

(tương tự với section cuối và successor_junction)
```

---

## `convert_signal()` — Đèn giao thông

### `convert_signal(xodr_road, pb_last_section)`
```
Với mỗi signal là đèn giao thông (is_traffic_light() == True):
  1. Tạo pb_signal với id = "signal_{road_id}_{signal_id}"
  2. Gọi _construct_signal_stopline()
  3. Gọi construct_signal_overlap() cho từng lane
```

### `_construct_signal_stopline(last_section_lanes, pb_signal)`
```
Lấy lane trái nhất và phải nhất trong section cuối road
→ lùi vào STOP_LINE_DISTANCE = 1.0m từ cuối:
    index = ceil(1.0 / sampling_length)
    left_point  = left_boundary[-index]
    right_point = right_boundary[-index]
→ Nối 2 điểm đó = đường stop line ngang qua làn đường
```

### `construct_signal_overlap(pb_lane, pb_signal)`
```
Tạo pb_overlap với id = "{lane_id}_{signal_id}"
Ghi nhận 2 object: lane và signal cùng tồn tại ở vị trí đó
Gán overlap_id vào cả pb_lane.overlap_id và pb_signal.overlap_id
→ Apollo dùng để biết đèn nào kiểm soát làn nào
```

---

## `convert_junctions()` — Ngã tư

### `_is_valid_junction(xodr_junction)`
Lọc junction không hợp lệ: junction chỉ có 1 connecting road hoặc 1 incoming road → bỏ qua.

### `construct_junction_polygon(xodr_junction)`
```
Duyệt connected_roads:
  → lấy get_cross_section(relation) → 2 điểm đầu/cuối mặt cắt ngang road

Tổng hợp tất cả điểm → tính polygon:
  ≤ 4 điểm → aabb_box (hình chữ nhật bao ngoài, axis-aligned)
  > 4 điểm → convex_hull (bao lồi)
```

### `convert_junctions()`
```
Với mỗi junction hợp lệ (polygon >= 3 điểm):
  pb_junction.id = junction_id
  pb_junction.polygon.point = danh sách (x, y, z=0)
```

---

## `save_map()`
Lưu `pb_map` ra 2 file:
```
pb_map → {output}.txt  (text_format, có thể đọc bằng text editor)
pb_map → {output}.bin  (binary SerializeToString, nhỏ hơn ~4.5x)
```

---

## Quy tắc đặt tên ID trong Apollo

| Đối tượng | Format ID | Ví dụ |
|---|---|---|
| Lane | `road_{road_id}_lane_{section_idx}_{lane_id}` | `road_5_lane_0_-1` |
| Signal | `signal_{road_id}_{signal_id}` | `signal_5_101` |
| Overlap | `{lane_id}_{signal_id}` | `road_5_lane_0_-1_signal_5_101` |
| Junction | giữ nguyên `junction_id` từ OpenDRIVE | `10` |

---

## Lưu ý quan trọng

1. **Thứ tự**: `convert_roads()` **phải chạy trước** `convert_junctions()` vì junction cần dùng road object đã được load và process.
2. **Lane trái (id > 0)**: s bị đảo ngược, predecessor/successor bị hoán đổi.
3. **Signal**: chỉ xử lý `is_traffic_light()`, `signal_references` chưa được implement (TODO).
4. **Z-axis**: mặc định bị tắt (`enable_z_axis=False`), chỉ lưu x, y.
5. **only_driving**: nếu `True` → chỉ convert lane type `driving`, bỏ qua các loại khác.
