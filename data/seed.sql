USE movie_ticket_db;

-- ==========================================
-- 1. MOVIES (3 NOW_SHOWING, 2 ENDED, 2 COMING_SOON)
-- ==========================================
INSERT INTO movies (
    movie_id, title, duration_minutes, release_date, rating, popularity,
    language, overview, rating_category, popularity_category, movie_age,
    poster_url, status
) VALUES
-- 3 NOW_SHOWING
('MOV_VN2_2026', 'Violent Night 2', 114, '2026-12-04', 7.4, 88.500, 'en',
 'Holiday action-comedy sequel as Santa Claus faces a new wave of seasonal threats.',
 'Good', 'High', 18, 'https://example.com/posters/violent-night-2.jpg', 'NOW_SHOWING'),

('MOV_ODYSSEY_2026', 'The Odyssey', 155, '2026-07-17', 8.3, 96.200, 'en',
 'Epic mythological adventure following Odysseus on his perilous journey home.',
 'High', 'High', 13, 'https://example.com/posters/the-odyssey-2026.jpg', 'NOW_SHOWING'),

('MOV_SMBND_2026', 'Spider-Man: Brand New Day', 138, '2026-07-31', 8.1, 99.100, 'en',
 'Peter Parker steps into a new chapter of street-level and multiverse stakes.',
 'High', 'High', 13, 'https://example.com/posters/spider-man-brand-new-day.jpg', 'NOW_SHOWING'),

-- 2 ENDED
('MOV_MOTU_2026', 'Masters of the Universe', 118, '2026-06-05', 6.8, 64.400, 'en',
 'Prince Adam returns to Eternia to reclaim the Sword of Power and confront Skeletor.',
 'Average', 'Medium', 13, 'https://example.com/posters/masters-of-the-universe-2026.jpg', 'ENDED'),

('MOV_DISCLOSURE_2026', 'Disclosure Day', 129, '2026-06-12', 7.5, 71.800, 'en',
 'Sci-fi thriller exploring humanity response as extraterrestrial contact unfolds.',
 'Good', 'Medium', 13, 'https://example.com/posters/disclosure-day-2026.jpg', 'ENDED'),

-- 2 COMING_SOON
('MOV_AVD_2026', 'Avengers: Doomsday', 150, '2026-12-18', NULL, 100.000, 'en',
 'Heroes across the multiverse unite as Doctor Doom emerges as a massive threat.',
 NULL, 'High', 13, 'https://example.com/posters/avengers-doomsday-2026.jpg', 'COMING_SOON'),

('MOV_BEEKEEPER2_2027', 'The Beekeeper 2', 112, '2027-01-15', NULL, 82.000, 'en',
 'High-stakes action sequel following a former operative back on a lethal mission.',
 NULL, 'High', 18, 'https://example.com/posters/the-beekeeper-2-2027.jpg', 'COMING_SOON');

-- ==========================================
-- 2. USERS (10 ACCOUNTS)
-- ==========================================
INSERT INTO users (
    full_name, email, phone_number, password_hash, membership_tier, loyalty_points
) VALUES
('Nguyễn Minh Anh', 'minhanh.nguyen@example.vn', '0901234501', '$2b$12$examplehash01minhanh', 'VIP', 420),
('Trần Quốc Bảo', 'quocbao.tran@example.vn', '0901234502', '$2b$12$examplehash02quocbao', 'MEMBER', 110),
('Lê Thu Thảo', 'thuthao.le@example.vn', '0901234503', '$2b$12$examplehash03thuthao', 'VVIP', 980),
('Phạm Hoàng Nam', 'hoangnam.pham@example.vn', '0901234504', '$2b$12$examplehash04hoangnam', 'MEMBER', 50),
('Hoàng Khánh Linh', 'khanhlinh.hoang@example.vn', '0901234505', '$2b$12$examplehash05khanhlinh', 'VIP', 310),
('Đặng Gia Huy', 'giahuy.dang@example.vn', '0901234506', '$2b$12$examplehash06giahuy', 'MEMBER', 185),
('Vũ Ngọc Mai', 'ngocmai.vu@example.vn', '0901234507', '$2b$12$examplehash07ngocmai', 'VIP', 540),
('Bùi Đức Anh', 'ducanh.bui@example.vn', '0901234508', '$2b$12$examplehash08ducanh', 'MEMBER', 0),
('Đỗ Phương Vy', 'phuongvy.do@example.vn', '0901234509', '$2b$12$examplehash09phuongvy', 'MEMBER', 230),
('Ngô Tuấn Kiệt', 'tuankiet.ngo@example.vn', '0901234510', '$2b$12$examplehash10tuankiet', 'VIP', 615);

-- ==========================================
-- 3. CITIES, THEATERS, AUDITORIUMS & SEATS
-- ==========================================
INSERT INTO cities (city_name) VALUES
('Hà Nội'),
('TP. Hồ Chí Minh'),
('Đà Nẵng');

INSERT INTO theaters (city_id, name, address, is_active) VALUES
(1, 'CGV Hà Nội Centerpoint', 'Tầng 5, 85 Lê Văn Lương, Thanh Xuân, Hà Nội', TRUE),
(1, 'CGV Vincom Bà Triệu', 'Tầng 6, 191 Bà Triệu, Hai Bà Trưng, Hà Nội', TRUE),
(2, 'CGV Vincom Landmark 81', 'Tầng B1, 720A Điện Biên Phủ, Bình Thạnh, TP. Hồ Chí Minh', TRUE),
(3, 'CGV Vincom Đà Nẵng', 'Tầng 4, 910A Ngô Quyền, Sơn Trà, Đà Nẵng', TRUE);

INSERT INTO auditoriums (theater_id, name, screen_format, total_seats) VALUES
(1, 'Rạp 1', '2D', 14),
(1, 'Rạp 2', 'IMAX', 10),
(2, 'Rạp 1', '3D', 8),
(3, 'Rạp 1', '2D', 10),
(4, 'Rạp 1', '2D', 10);

-- Seats for Auditorium 1 (14 seats: A1-A5 STANDARD, B1-B5 VIP, C1-C4 SWEETBOX counted as 1 seat each)
INSERT INTO seats (auditorium_id, row_label, seat_number, seat_type, is_active) VALUES
(1, 'A', 1, 'STANDARD', TRUE), (1, 'A', 2, 'STANDARD', TRUE), (1, 'A', 3, 'STANDARD', TRUE),
(1, 'A', 4, 'STANDARD', TRUE), (1, 'A', 5, 'STANDARD', TRUE),
(1, 'B', 1, 'VIP', TRUE),      (1, 'B', 2, 'VIP', TRUE),      (1, 'B', 3, 'VIP', TRUE),
(1, 'B', 4, 'VIP', TRUE),      (1, 'B', 5, 'VIP', TRUE),
(1, 'C', 1, 'COUPLE', TRUE),   (1, 'C', 2, 'COUPLE', TRUE),   (1, 'C', 3, 'COUPLE', TRUE),
(1, 'C', 4, 'COUPLE', TRUE);

-- Seats for Auditorium 2 (10 seats)
INSERT INTO seats (auditorium_id, row_label, seat_number, seat_type, is_active) VALUES
(2, 'A', 1, 'STANDARD', TRUE), (2, 'A', 2, 'STANDARD', TRUE), (2, 'A', 3, 'STANDARD', TRUE),
(2, 'A', 4, 'STANDARD', TRUE), (2, 'A', 5, 'STANDARD', TRUE),
(2, 'B', 1, 'VIP', TRUE),      (2, 'B', 2, 'VIP', TRUE),      (2, 'B', 3, 'VIP', TRUE),
(2, 'B', 4, 'COUPLE', TRUE),   (2, 'B', 5, 'COUPLE', TRUE);

-- Seats for Auditorium 3 (8 Sweetbox / Couple seats, 1 seat each)
INSERT INTO seats (auditorium_id, row_label, seat_number, seat_type, is_active) VALUES
(3, 'S', 1, 'COUPLE', TRUE), (3, 'S', 2, 'COUPLE', TRUE), (3, 'S', 3, 'COUPLE', TRUE),
(3, 'S', 4, 'COUPLE', TRUE), (3, 'S', 5, 'COUPLE', TRUE), (3, 'S', 6, 'COUPLE', TRUE),
(3, 'S', 7, 'COUPLE', TRUE), (3, 'S', 8, 'COUPLE', TRUE);

-- Seats for Auditorium 4 & 5
INSERT INTO seats (auditorium_id, row_label, seat_number, seat_type, is_active) VALUES
(4, 'A', 1, 'STANDARD', TRUE), (4, 'A', 2, 'STANDARD', TRUE), (4, 'A', 3, 'STANDARD', TRUE),
(4, 'A', 4, 'STANDARD', TRUE), (4, 'B', 1, 'VIP', TRUE),      (4, 'B', 2, 'VIP', TRUE),
(4, 'B', 3, 'VIP', TRUE),      (4, 'B', 4, 'VIP', TRUE),      (4, 'C', 1, 'COUPLE', TRUE),
(4, 'C', 2, 'COUPLE', TRUE),
(5, 'A', 1, 'STANDARD', TRUE), (5, 'A', 2, 'STANDARD', TRUE), (5, 'A', 3, 'STANDARD', TRUE),
(5, 'A', 4, 'STANDARD', TRUE), (5, 'B', 1, 'VIP', TRUE),      (5, 'B', 2, 'VIP', TRUE),
(5, 'B', 3, 'VIP', TRUE),      (5, 'B', 4, 'VIP', TRUE),      (5, 'C', 1, 'COUPLE', TRUE),
(5, 'C', 2, 'COUPLE', TRUE);

-- ==========================================
-- 4. SHOWTIMES (For the 3 NOW_SHOWING Movies)
-- ==========================================
INSERT INTO showtimes (
    movie_id, auditorium_id, show_date, start_time, end_time,
    base_ticket_price, vip_surcharge, couple_surcharge, status
) VALUES
('MOV_VN2_2026', 1, '2026-12-04', '14:00:00.000000', '15:54:00.000000', 105000, 10000, 30000, 'SELLING'),
('MOV_VN2_2026', 1, '2026-12-04', '19:30:00.000000', '21:24:00.000000', 125000, 10000, 30000, 'SELLING'),
('MOV_ODYSSEY_2026', 2, '2026-12-04', '18:00:00.000000', '20:35:00.000000', 145000, 15000, 40000, 'SELLING'),
('MOV_SMBND_2026', 3, '2026-12-04', '20:00:00.000000', '22:18:00.000000', 115000, 0, 35000, 'SELLING'),
('MOV_VN2_2026', 4, '2026-12-05', '16:30:00.000000', '18:24:00.000000', 110000, 10000, 28000, 'SELLING'),
('MOV_ODYSSEY_2026', 5, '2026-12-05', '19:00:00.000000', '21:35:00.000000', 105000, 10000, 28000, 'SELLING');

INSERT INTO showtime_seats
SELECT sh.showtime_id, s.seat_id
FROM showtimes sh
JOIN seats s
ON sh.auditorium_id=s.auditorium_id AND s.is_active=TRUE;

-- ==========================================
-- 5. CONCESSIONS & COMBOS (Manual Discount Price + Optional Expiration)
-- ==========================================
INSERT INTO concessions (
    concession_id, name, item_type, category, description,
    price, expires_at, is_available, image_url
) VALUES
-- Single items
(1, 'Bắp Ngọt Lớn (Sweet Popcorn L)', 'SINGLE', 'POPCORN', '1 hộp bắp rang bơ vị ngọt cỡ lớn', 65000, NULL, TRUE, 'https://example.com/snacks/popcorn-sweet-l.jpg'),
(2, 'Bắp Phô Mai Lớn (Cheese Popcorn L)', 'SINGLE', 'POPCORN', '1 hộp bắp rang bơ vị phô mai cỡ lớn', 75000, NULL, TRUE, 'https://example.com/snacks/popcorn-cheese-l.jpg'),
(3, 'Nước Ngọt Siêu Lớn (Coca/Sprite XL)', 'SINGLE', 'DRINK', '1 ly nước ngọt có gas cỡ siêu lớn', 38000, NULL, TRUE, 'https://example.com/snacks/drink-xl.jpg'),
(4, 'Snack Khoai Tây / Xúc Xích', 'SINGLE', 'SNACK', '1 phần snack hoặc xúc xích nóng', 45000, NULL, TRUE, 'https://example.com/snacks/snack-hotdog.jpg'),

-- Combos (priced lower than sum of parts; some with expiration date)
-- Sum of 1 Bắp Ngọt L (65k) + 1 Nước XL (38k) = 103k -> Combo priced at 95k
(5, 'My Combo', 'COMBO', 'COMBO', '1 Bắp Ngọt Lớn + 1 Nước Ngọt Siêu Lớn', 95000, NULL, TRUE, 'https://example.com/snacks/my-combo.jpg'),

-- Sum of 1 Bắp Ngọt L (65k) + 2 Nước XL (76k) + 1 Snack (45k) = 186k -> Holiday promo combo at 135k with expiry
(6, 'Holiday Party Combo', 'COMBO', 'COMBO', '1 Bắp Ngọt Lớn + 2 Nước Ngọt Siêu Lớn + 1 Snack', 135000, '2026-12-31 23:59:59', TRUE, 'https://example.com/snacks/holiday-combo.jpg'),

-- Expired combo example (past 2026-12-04 11:24:00)
(7, 'Autumn Flash Combo', 'COMBO', 'COMBO', 'Ưu đãi mùa thu đã kết thúc', 85000, '2026-11-30 23:59:59', FALSE, 'https://example.com/snacks/autumn-combo.jpg');

INSERT INTO combo_items (combo_id, component_id, quantity) VALUES
(5, 1, 1), (5, 3, 1),
(6, 1, 1), (6, 3, 2), (6, 4, 1),
(7, 1, 1), (7, 3, 1);

-- ==========================================
-- 6. VOUCHERS & USER VOUCHER WALLETS
-- ==========================================
INSERT INTO vouchers (
    voucher_id, code, title, description, discount_type, discount_value,
    max_discount_amount, min_order_amount, valid_from, valid_until,
    max_total_uses, current_uses, is_active
) VALUES
(1, 'CGVDEC20', 'Giảm 20% tối đa 40.000đ', 'Áp dụng cho đơn đặt vé và bắp nước tháng 12', 'PERCENT', 20, 40000, 100000, '2026-12-01 00:00:00.000000', '2026-12-31 23:59:59', 500, 1, TRUE),
(2, 'VIP30K', 'Giảm ngay 30.000đ', 'Áp dụng cho đơn từ 150.000đ trở lên', 'FIXED_AMOUNT', 30000, 30000, 150000, '2026-12-01 00:00:00.000000', '2026-12-25 23:59:59', 200, 0, TRUE);

INSERT INTO user_vouchers (user_id, voucher_id, status, assigned_at, used_at) VALUES
(1, 1, 'AVAILABLE', '2026-12-01 09:00:00.000000', NULL),
(1, 2, 'AVAILABLE', '2026-12-01 09:00:00.000000', NULL),
(2, 1, 'USED', '2026-12-01 10:00:00.000000', '2026-12-04 10:15:00.000000'),
(3, 2, 'AVAILABLE', '2026-12-02 08:30:00.000000', NULL);

-- ==========================================
-- 7. ACTIVE 5-MINUTE SEAT HOLD (User 3 on Showtime 1)
-- ==========================================
INSERT INTO seat_holds (hold_id, user_id, showtime_id, hold_started_at, expires_at, status) VALUES
(1, 3, 1, '2026-12-04 11:22:00.000000', '2026-12-04 11:27:00.000000', 'ACTIVE');

INSERT INTO seat_hold_items (hold_id, showtime_id, seat_id, created_at) VALUES
(1, 1, 6, '2026-12-04 11:22:05'),
(1, 1, 7, '2026-12-04 11:22:06');

-- ==========================================
-- 8. SAMPLE CONFIRMED BOOKING, PAYMENT & ANALYTICS (User 2 on Showtime 1)
-- ==========================================
-- 2 STANDARD seats @ 105,000 = 210,000 + My Combo (95,000) = 305,000; 20% voucher (max 40k) -> -40,000 = 265,000
INSERT INTO bookings (
    booking_id, user_id, showtime_id, hold_id, voucher_id,
    ticket_subtotal, concession_subtotal, discount_amount, total_amount,
    booking_status, booked_at, confirmed_at
) VALUES
('BK_20261204_0001', 2,  1, NULL, 1,    210000, 95000,  40000, 265000, 'CONFIRMED', '2026-12-04 10:12:00.000000', '2026-12-04 10:15:00.000000'),
('BK_20261204_0002', 1,  1, NULL, 2,    230000, 135000, 30000, 335000, 'CONFIRMED', '2026-12-04 11:05:00.000000', '2026-12-04 11:08:00.000000'),
('BK_20261204_0003', 4,  2, NULL, 1,    155000, 95000,  40000, 210000, 'CONFIRMED', '2026-12-04 12:10:00.000000', '2026-12-04 12:13:00.000000'),
('BK_20261204_0004', 5,  3, NULL, NULL, 320000, 65000,  0,     385000, 'CONFIRMED', '2026-12-04 13:20:00.000000', '2026-12-04 13:22:00.000000'),
('BK_20261204_0005', 6,  4, NULL, NULL, 300000, 38000,  0,     338000, 'CONFIRMED', '2026-12-04 14:40:00.000000', '2026-12-04 14:43:00.000000'),
('BK_20261204_0006', 7,  5, NULL, 2,    330000, 135000, 30000, 435000, 'CONFIRMED', '2026-12-04 15:15:00.000000', '2026-12-04 15:18:00.000000'),
('BK_20261204_0007', 8,  6, NULL, NULL, 230000, 75000,  0,     305000, 'CONFIRMED', '2026-12-04 16:00:00.000000', '2026-12-04 16:04:00.000000'),
('BK_20261204_0008', 9,  2, NULL, NULL, 250000, 45000,  0,     295000, 'CONFIRMED', '2026-12-04 17:10:00.000000', '2026-12-04 17:12:00.000000'),
('BK_20261204_0009', 10, 3, NULL, 1,    185000, 95000,  40000, 240000, 'CONFIRMED', '2026-12-04 17:45:00.000000', '2026-12-04 17:48:00.000000');

INSERT INTO booking_seats (booking_id, showtime_id, seat_id, seat_price) VALUES
('BK_20261204_0001', 1, 1,  105000),
('BK_20261204_0001', 1, 2,  105000),
('BK_20261204_0002', 1, 8,  115000),
('BK_20261204_0002', 1, 9,  115000),
('BK_20261204_0003', 2, 11, 155000),
('BK_20261204_0004', 3, 21, 160000),
('BK_20261204_0004', 3, 22, 160000),
('BK_20261204_0005', 4, 25, 150000),
('BK_20261204_0005', 4, 26, 150000),
('BK_20261204_0006', 5, 33, 110000),
('BK_20261204_0006', 5, 34, 110000),
('BK_20261204_0006', 5, 35, 110000),
('BK_20261204_0007', 6, 47, 115000),
('BK_20261204_0007', 6, 48, 115000),
('BK_20261204_0008', 2, 3,  125000),
('BK_20261204_0008', 2, 4,  125000),
('BK_20261204_0009', 3, 24, 185000);;

INSERT INTO booking_concessions (booking_id, concession_id, quantity, unit_price, line_total) VALUES
('BK_20261204_0001', 5, 1, 95000,  95000),
('BK_20261204_0002', 6, 1, 135000, 135000),
('BK_20261204_0003', 5, 1, 95000,  95000),
('BK_20261204_0004', 1, 1, 65000,  65000),
('BK_20261204_0005', 3, 1, 38000,  38000),
('BK_20261204_0006', 6, 1, 135000, 135000),
('BK_20261204_0007', 2, 1, 75000,  75000),
('BK_20261204_0008', 4, 1, 45000,  45000),
('BK_20261204_0009', 5, 1, 95000,  95000);

INSERT INTO payments (
    booking_id, payment_method, amount, transaction_ref, status, paid_at, created_at
) VALUES
('BK_20261204_0001', 'MOMO',               265000, 'MOMO_TXN_20261204_88421', 'SUCCESS', '2026-12-04 10:15:00.000000', '2026-12-04 10:13:00.000000'),
('BK_20261204_0002', 'ZALOPAY',            335000, 'ZLP_TXN_20261204_88422',  'SUCCESS', '2026-12-04 11:08:00.000000', '2026-12-04 11:06:00.000000'),
('BK_20261204_0003', 'VNPAY',              210000, 'VNP_TXN_20261204_88423',  'SUCCESS', '2026-12-04 12:13:00.000000', '2026-12-04 12:11:00.000000'),
('BK_20261204_0004', 'MOMO',               385000, 'MOMO_TXN_20261204_88424', 'SUCCESS', '2026-12-04 13:22:00.000000', '2026-12-04 13:21:00.000000'),
('BK_20261204_0005', 'DOMESTIC_CARD',      338000, 'DC_TXN_20261204_88425',   'SUCCESS', '2026-12-04 14:43:00.000000', '2026-12-04 14:41:00.000000'),
('BK_20261204_0006', 'MOMO',               435000, 'MOMO_TXN_20261204_88426', 'SUCCESS', '2026-12-04 15:18:00.000000', '2026-12-04 15:16:00.000000'),
('BK_20261204_0007', 'ZALOPAY',            305000, 'ZLP_TXN_20261204_88427',  'SUCCESS', '2026-12-04 16:04:00.000000', '2026-12-04 16:02:00.000000'),
('BK_20261204_0008', 'VNPAY',              295000, 'VNP_TXN_20261204_88428',  'SUCCESS', '2026-12-04 17:12:00.000000', '2026-12-04 17:10:00.000000'),
('BK_20261204_0009', 'INTERNATIONAL_CARD', 240000, 'IC_TXN_20261204_88429',   'SUCCESS', '2026-12-04 17:48:00.000000', '2026-12-04 17:46:00.000000');

INSERT INTO booking_analytics (
    booking_id, movie_id, movie_name, city, theater,
    tickets, ticket_price, concession_amount, discount_amount, total_amount,
    booking_status, booking_time, booking_date, booking_hour, revenue_category
) VALUES
('BK_20261204_0001', 'MOV_VN2_2026', 'Violent Night 2', 'Hà Nội', 'CGV Hà Nội Centerpoint',
 2, 105000, 95000, 40000, 265000,
 'CONFIRMED', '2026-12-04 10:15:00.000000', '2026-12-04', 10, 'Medium');