CREATE DATABASE IF NOT EXISTS movie_ticket_db
  CHARACTER SET utf8mb4
  COLLATE utf8mb4_unicode_ci;

USE movie_ticket_db;

SET FOREIGN_KEY_CHECKS = 0;

DROP TABLE IF EXISTS booking_analytics;
DROP TABLE IF EXISTS payments;
DROP TABLE IF EXISTS booking_concessions;
DROP TABLE IF EXISTS booking_seats;
DROP TABLE IF EXISTS bookings;
DROP TABLE IF EXISTS seat_hold_items;
DROP TABLE IF EXISTS seat_holds;
DROP TABLE IF EXISTS showtimes;
DROP TABLE IF EXISTS showtime_seats;
DROP TABLE IF EXISTS seats;
DROP TABLE IF EXISTS auditoriums;
DROP TABLE IF EXISTS theaters;
DROP TABLE IF EXISTS cities;
DROP TABLE IF EXISTS combo_items;
DROP TABLE IF EXISTS concessions;
DROP TABLE IF EXISTS user_vouchers;
DROP TABLE IF EXISTS vouchers;
DROP TABLE IF EXISTS users;
DROP TABLE IF EXISTS movies;
DROP TABLE IF EXISTS dash_ceo_overview_city_theater;
DROP TABLE IF EXISTS dash_movie_demand_forecast;
DROP TABLE IF EXISTS dash_concessions_summary;
DROP TABLE IF EXISTS dash_booking_behavior_summary;
DROP TABLE IF EXISTS dash_payment_methods_summary;
DROP TABLE IF EXISTS dash_loyalty_vouchers_summary;

SET FOREIGN_KEY_CHECKS = 1;

CREATE TABLE IF NOT EXISTS movies (
    movie_id VARCHAR(50) PRIMARY KEY,
    title VARCHAR(255) NOT NULL,
    duration_minutes INT NOT NULL DEFAULT 120,
    release_date DATE,
    rating DECIMAL(3,1),
    popularity DECIMAL(12,3),
    language VARCHAR(20),
    overview TEXT,
    rating_category VARCHAR(20),
    popularity_category VARCHAR(20),
    movie_age INT,
    poster_url VARCHAR(500),
    status ENUM('COMING_SOON', 'NOW_SHOWING', 'ENDED') NOT NULL DEFAULT 'NOW_SHOWING',
    CONSTRAINT chk_movies_duration CHECK (duration_minutes > 0),
    CONSTRAINT chk_movies_rating CHECK (rating IS NULL OR (rating >= 0 AND rating <= 10)),
    CONSTRAINT chk_movies_popularity CHECK (popularity IS NULL OR popularity >= 0),
    CONSTRAINT chk_movies_age CHECK (movie_age IS NULL OR movie_age >= 0)
) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS cities (
    city_id INT AUTO_INCREMENT PRIMARY KEY,
    city_name VARCHAR(100) NOT NULL UNIQUE
) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS theaters (
    theater_id INT AUTO_INCREMENT PRIMARY KEY,
    city_id INT NOT NULL,
    name VARCHAR(150) NOT NULL,
    address VARCHAR(255) NOT NULL,
    is_active BOOLEAN NOT NULL DEFAULT TRUE,
    CONSTRAINT fk_theaters_city FOREIGN KEY (city_id) REFERENCES cities(city_id),
    UNIQUE KEY uq_theater_city_name (city_id, name)
) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS auditoriums (
    auditorium_id INT AUTO_INCREMENT PRIMARY KEY,
    theater_id INT NOT NULL,
    name VARCHAR(100) NOT NULL,
    screen_format ENUM('2D', '3D', 'IMAX', '4DX') NOT NULL DEFAULT '2D',
    total_seats INT NOT NULL,
    CONSTRAINT fk_auditoriums_theater FOREIGN KEY (theater_id) REFERENCES theaters(theater_id),
    CONSTRAINT chk_auditoriums_total_seats CHECK (total_seats > 0),
    UNIQUE KEY uq_auditorium_theater_name (theater_id, name)
) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS seats (
    seat_id INT AUTO_INCREMENT PRIMARY KEY,
    auditorium_id INT NOT NULL,
    row_label VARCHAR(5) NOT NULL,
    seat_number INT NOT NULL,
    seat_type ENUM('STANDARD', 'VIP', 'COUPLE') NOT NULL DEFAULT 'STANDARD',
    is_active BOOLEAN NOT NULL DEFAULT TRUE,
    CONSTRAINT fk_seats_auditorium FOREIGN KEY (auditorium_id) REFERENCES auditoriums(auditorium_id),
    CONSTRAINT chk_seat_number CHECK (seat_number > 0),
    UNIQUE KEY uq_seat_position (auditorium_id, row_label, seat_number)
) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS showtimes (
    showtime_id BIGINT AUTO_INCREMENT PRIMARY KEY,
    movie_id VARCHAR(50) NOT NULL,
    auditorium_id INT NOT NULL,
    show_date DATE NOT NULL,
    start_time TIME NOT NULL,
    end_time TIME NOT NULL,
    base_ticket_price BIGINT NOT NULL,
    vip_surcharge BIGINT NOT NULL DEFAULT 0,
    couple_surcharge BIGINT NOT NULL DEFAULT 0,
    status ENUM('SCHEDULED', 'SELLING', 'SOLD_OUT', 'CANCELLED', 'FINISHED') NOT NULL DEFAULT 'SELLING',
    CONSTRAINT fk_showtimes_movie FOREIGN KEY (movie_id) REFERENCES movies(movie_id),
    CONSTRAINT fk_showtimes_auditorium FOREIGN KEY (auditorium_id) REFERENCES auditoriums(auditorium_id),
    CONSTRAINT chk_showtime_base_price CHECK (base_ticket_price >= 0),
    CONSTRAINT chk_showtime_vip_surcharge CHECK (vip_surcharge >= 0),
    CONSTRAINT chk_showtime_couple_surcharge CHECK (couple_surcharge >= 0),
    KEY idx_showtimes_lookup (auditorium_id, show_date, movie_id)
) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS showtime_seats (
    showtime_id BIGINT NOT NULL,
    seat_id INT NOT NULL,
    PRIMARY KEY (showtime_id, seat_id),
    CONSTRAINT fk_showtime_seats_showtime FOREIGN KEY (showtime_id) REFERENCES showtimes(showtime_id),
    CONSTRAINT fk_showtime_seats_seat FOREIGN KEY (seat_id) REFERENCES seats(seat_id)
) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS users (
    user_id BIGINT AUTO_INCREMENT PRIMARY KEY,
    full_name VARCHAR(150) NOT NULL,
    email VARCHAR(180) NOT NULL UNIQUE,
    phone_number VARCHAR(20) UNIQUE,
    password_hash VARCHAR(255) NOT NULL,
    membership_tier ENUM('MEMBER', 'VIP', 'VVIP') NOT NULL DEFAULT 'MEMBER',
    loyalty_points INT NOT NULL DEFAULT 0,
    created_at TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    updated_at TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6),
    CONSTRAINT chk_user_points CHECK (loyalty_points >= 0)
) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS vouchers (
    voucher_id BIGINT AUTO_INCREMENT PRIMARY KEY,
    code VARCHAR(40) NOT NULL UNIQUE,
    title VARCHAR(150) NOT NULL,
    description VARCHAR(255),
    discount_type ENUM('PERCENT', 'FIXED_AMOUNT') NOT NULL,
    discount_value BIGINT NOT NULL,
    max_discount_amount BIGINT,
    min_order_amount BIGINT NOT NULL DEFAULT 0,
    valid_from DATETIME(6) NOT NULL,
    valid_until DATETIME(6) NOT NULL,
    max_total_uses INT,
    current_uses INT NOT NULL DEFAULT 0,
    is_active BOOLEAN NOT NULL DEFAULT TRUE,
    CONSTRAINT chk_voucher_discount_value CHECK (discount_value > 0),
    CONSTRAINT chk_voucher_min_order CHECK (min_order_amount >= 0),
    CONSTRAINT chk_voucher_dates CHECK (valid_until > valid_from),
    CONSTRAINT chk_voucher_uses CHECK (current_uses >= 0 AND (max_total_uses IS NULL OR current_uses <= max_total_uses))
) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS user_vouchers (
    user_voucher_id BIGINT AUTO_INCREMENT PRIMARY KEY,
    user_id BIGINT NOT NULL,
    voucher_id BIGINT NOT NULL,
    status ENUM('AVAILABLE', 'USED', 'EXPIRED') NOT NULL DEFAULT 'AVAILABLE',
    assigned_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    used_at DATETIME(6),
    CONSTRAINT fk_uv_user FOREIGN KEY (user_id) REFERENCES users(user_id),
    CONSTRAINT fk_uv_voucher FOREIGN KEY (voucher_id) REFERENCES vouchers(voucher_id),
    UNIQUE KEY uq_user_voucher_once (user_id, voucher_id)
) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS concessions (
    concession_id BIGINT AUTO_INCREMENT PRIMARY KEY,
    name VARCHAR(150) NOT NULL,
    item_type ENUM('SINGLE', 'COMBO') NOT NULL DEFAULT 'SINGLE',
    category ENUM('POPCORN', 'DRINK', 'SNACK', 'COMBO') NOT NULL,
    description VARCHAR(255),
    price BIGINT NOT NULL,
    expires_at DATETIME(6) NULL,
    is_available BOOLEAN NOT NULL DEFAULT TRUE,
    image_url VARCHAR(500),
    CONSTRAINT chk_concession_price CHECK (price >= 0)
) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS combo_items (
    combo_item_id BIGINT AUTO_INCREMENT PRIMARY KEY,
    combo_id BIGINT NOT NULL,
    component_id BIGINT NOT NULL,
    quantity INT NOT NULL DEFAULT 1,
    CONSTRAINT fk_combo_parent FOREIGN KEY (combo_id) REFERENCES concessions(concession_id),
    CONSTRAINT fk_combo_component FOREIGN KEY (component_id) REFERENCES concessions(concession_id),
    CONSTRAINT chk_combo_qty CHECK (quantity > 0),
    CONSTRAINT chk_combo_not_self CHECK (combo_id <> component_id),
    UNIQUE KEY uq_combo_component (combo_id, component_id)
) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS seat_holds (
    hold_id BIGINT AUTO_INCREMENT PRIMARY KEY,
    user_id BIGINT NOT NULL,
    showtime_id BIGINT NOT NULL,
    hold_started_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    expires_at DATETIME(6) NOT NULL,
    -- ACTIVE (reserved seat), EXPIRED (timed out), CONVERTED (ticket purchased), RELEASED (manually cancelled).
    status ENUM('ACTIVE', 'EXPIRED', 'CONVERTED', 'RELEASED') NOT NULL DEFAULT 'ACTIVE',
    CONSTRAINT fk_hold_user FOREIGN KEY (user_id) REFERENCES users(user_id),
    CONSTRAINT fk_hold_showtime FOREIGN KEY (showtime_id) REFERENCES showtimes(showtime_id),
    CONSTRAINT chk_hold_window CHECK (expires_at > hold_started_at),
    KEY idx_holds_showtime_status (showtime_id, status, expires_at),
    KEY idx_holds_expiry_cleanup (status, expires_at)
) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS seat_hold_items (
    hold_item_id BIGINT AUTO_INCREMENT PRIMARY KEY,
    hold_id BIGINT NOT NULL,
    showtime_id BIGINT NOT NULL,
    seat_id INT NOT NULL,
    created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    CONSTRAINT fk_hold_item_hold FOREIGN KEY (hold_id) REFERENCES seat_holds(hold_id) ON DELETE CASCADE,
    CONSTRAINT fk_hold_item_showtime FOREIGN KEY (showtime_id) REFERENCES showtimes(showtime_id),
    CONSTRAINT fk_hold_item_seat FOREIGN KEY (seat_id) REFERENCES seats(seat_id),
    UNIQUE KEY uq_active_seat_per_showtime (showtime_id, seat_id)
) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS bookings (
    booking_id VARCHAR(50) PRIMARY KEY,
    user_id BIGINT NOT NULL,
    showtime_id BIGINT NOT NULL,
    hold_id BIGINT,
    voucher_id BIGINT,
    ticket_subtotal BIGINT NOT NULL DEFAULT 0,
    concession_subtotal BIGINT NOT NULL DEFAULT 0,
    discount_amount BIGINT NOT NULL DEFAULT 0,
    total_amount BIGINT NOT NULL DEFAULT 0,
    booking_status ENUM('PENDING_PAYMENT', 'CONFIRMED', 'CANCELLED', 'EXPIRED') NOT NULL DEFAULT 'PENDING_PAYMENT',
    booked_at TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    confirmed_at TIMESTAMP(6) NULL,
    CONSTRAINT fk_bookings_user FOREIGN KEY (user_id) REFERENCES users(user_id),
    CONSTRAINT fk_bookings_showtime FOREIGN KEY (showtime_id) REFERENCES showtimes(showtime_id),
    CONSTRAINT fk_bookings_hold FOREIGN KEY (hold_id) REFERENCES seat_holds(hold_id),
    CONSTRAINT fk_bookings_voucher FOREIGN KEY (voucher_id) REFERENCES vouchers(voucher_id),
    CONSTRAINT chk_booking_ticket_sub CHECK (ticket_subtotal >= 0),
    CONSTRAINT chk_booking_concession_sub CHECK (concession_subtotal >= 0),
    CONSTRAINT chk_booking_discount CHECK (discount_amount >= 0),
    CONSTRAINT chk_booking_total CHECK (total_amount >= 0),
    KEY idx_bookings_user_time (user_id, booked_at)
) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS booking_seats (
    booking_seat_id BIGINT AUTO_INCREMENT PRIMARY KEY,
    booking_id VARCHAR(50) NOT NULL,
    showtime_id BIGINT NOT NULL,
    seat_id INT NOT NULL,
    seat_price BIGINT NOT NULL,
    CONSTRAINT fk_bs_booking FOREIGN KEY (booking_id) REFERENCES bookings(booking_id) ON DELETE CASCADE,
    CONSTRAINT fk_bs_showtime FOREIGN KEY (showtime_id) REFERENCES showtimes(showtime_id),
    CONSTRAINT fk_bs_seat FOREIGN KEY (seat_id) REFERENCES seats(seat_id),
    CONSTRAINT chk_bs_price CHECK (seat_price >= 0),
    UNIQUE KEY uq_booked_seat_showtime (showtime_id, seat_id)
) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS booking_concessions (
    booking_concession_id BIGINT AUTO_INCREMENT PRIMARY KEY,
    booking_id VARCHAR(50) NOT NULL,
    concession_id BIGINT NOT NULL,
    quantity INT NOT NULL,
    unit_price BIGINT NOT NULL,
    line_total BIGINT NOT NULL,
    CONSTRAINT fk_bc_booking FOREIGN KEY (booking_id) REFERENCES bookings(booking_id) ON DELETE CASCADE,
    CONSTRAINT fk_bc_concession FOREIGN KEY (concession_id) REFERENCES concessions(concession_id),
    CONSTRAINT chk_bc_qty CHECK (quantity > 0),
    CONSTRAINT chk_bc_unit_price CHECK (unit_price >= 0),
    CONSTRAINT chk_bc_line_total CHECK (line_total >= 0)
) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS payments (
    payment_id BIGINT AUTO_INCREMENT PRIMARY KEY,
    booking_id VARCHAR(50) NOT NULL,
    payment_method ENUM('VNPAY', 'MOMO', 'ZALOPAY', 'DOMESTIC_CARD', 'INTERNATIONAL_CARD', 'BANK_TRANSFER') NOT NULL,
    amount BIGINT NOT NULL,
    transaction_ref VARCHAR(120) UNIQUE,
    status ENUM('INITIATED', 'SUCCESS', 'FAILED', 'REFUNDED') NOT NULL DEFAULT 'INITIATED',
    paid_at TIMESTAMP(6) NULL,
    created_at TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    CONSTRAINT fk_payments_booking FOREIGN KEY (booking_id) REFERENCES bookings(booking_id),
    CONSTRAINT chk_payment_amount CHECK (amount >= 0)
) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS booking_analytics (
    booking_id VARCHAR(50) PRIMARY KEY,
    movie_id VARCHAR(50) NOT NULL,
    movie_name VARCHAR(255) NOT NULL,
    city VARCHAR(100) NOT NULL,
    theater VARCHAR(150) NOT NULL,

    tickets INT NOT NULL,
    ticket_price BIGINT NOT NULL,
    concession_amount BIGINT NOT NULL DEFAULT 0,
    discount_amount BIGINT NOT NULL DEFAULT 0,
    total_amount BIGINT NOT NULL,

    booking_status ENUM('CONFIRMED', 'CANCELLED') NOT NULL,
    booking_time TIMESTAMP(6) NOT NULL,
    booking_date DATE NOT NULL,
    booking_hour INT NOT NULL,
    revenue_category ENUM('Low', 'Medium', 'High') NOT NULL,

    CONSTRAINT chk_booking_movies FOREIGN KEY (movie_id) REFERENCES movies(movie_id),
    CONSTRAINT chk_booking_tickets CHECK (tickets > 0),
    CONSTRAINT chk_booking_ticket_price CHECK (ticket_price >= 0),
    CONSTRAINT chk_booking_concession_amt CHECK (concession_amount >= 0),
    CONSTRAINT chk_booking_discount_amt CHECK (discount_amount >= 0),
    CONSTRAINT chk_booking_total_amount CHECK (total_amount >= 0),
    CONSTRAINT chk_booking_hour CHECK (booking_hour BETWEEN 0 AND 23)
) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS dash_ceo_overview_city_theater (
    city VARCHAR(100) NOT NULL,
    theater VARCHAR(150) NOT NULL,
    screen_format VARCHAR(20) NOT NULL,
    time_slot VARCHAR(20) NOT NULL,
    seat_type VARCHAR(20) NOT NULL,
    booking_date DATE NOT NULL,

    confirmed_bookings BIGINT NOT NULL DEFAULT 0,
    cancelled_bookings BIGINT NOT NULL DEFAULT 0,
    total_bookings BIGINT NOT NULL DEFAULT 0,
    confirmation_rate DECIMAL(6, 4) NOT NULL DEFAULT 0.0000,

    effective_seats_booked BIGINT NOT NULL DEFAULT 0,
    seat_total_capacity BIGINT NOT NULL DEFAULT 0,
    occupancy_ratio_pct DECIMAL(6, 2) NOT NULL DEFAULT 0.00,
    occupancy_tier VARCHAR(16) NOT NULL DEFAULT 'Slow',

    confirmed_revenue BIGINT NOT NULL DEFAULT 0,
    gross_revenue BIGINT NOT NULL DEFAULT 0,
    discount_total BIGINT NOT NULL DEFAULT 0,
    concession_revenue BIGINT NOT NULL DEFAULT 0,
    revenue_share_overall DECIMAL(6, 4) NOT NULL DEFAULT 0.0000,
    revenue_share_city DECIMAL(6, 4) NOT NULL DEFAULT 0.0000,
    prev_day_revenue BIGINT NOT NULL DEFAULT 0,
    revenue_dod_change_pct DECIMAL(8, 2) NOT NULL DEFAULT 0.00,
    ceo_health_score DECIMAL(5, 2) NOT NULL DEFAULT 0.00,

    updated_at TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6),
    PRIMARY KEY (city, theater, screen_format, time_slot, seat_type, booking_date),
    KEY idx_ceo_city_date (city, booking_date),
    KEY idx_ceo_tier (occupancy_tier)
) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS dash_movie_demand_forecast (
    forecast_date DATE NOT NULL,
    movie_id VARCHAR(50) NOT NULL,
    movie_name VARCHAR(255) NOT NULL,
    city VARCHAR(100) NOT NULL,
    horizon_day INT NOT NULL,

    historical_tickets BIGINT NOT NULL DEFAULT 0,
    ema_daily_tickets DOUBLE NOT NULL DEFAULT 0.0,
    predicted_tickets DOUBLE NOT NULL DEFAULT 0.0,
    lower_bound_tickets DOUBLE NOT NULL DEFAULT 0.0,
    upper_bound_tickets DOUBLE NOT NULL DEFAULT 0.0,
    model_version VARCHAR(32) NOT NULL DEFAULT 'ema_v1',

    updated_at TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6),
    PRIMARY KEY (forecast_date, movie_id, city, horizon_day),
    KEY idx_forecast_movie_city (movie_id, city, forecast_date)
) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS dash_concessions_summary (
    city VARCHAR(100) NOT NULL,
    theater VARCHAR(150) NOT NULL,
    time_slot VARCHAR(20) NOT NULL,
    concession_id BIGINT NOT NULL,
    item_type VARCHAR(20) NOT NULL,
    membership_tier VARCHAR(20) NOT NULL,
    used_voucher_flag INT NOT NULL DEFAULT 0,

    concession_name VARCHAR(150) NOT NULL,
    category VARCHAR(20) NOT NULL,
    expiry_status VARCHAR(20) NOT NULL DEFAULT 'NO_EXPIRY',

    concession_bookings BIGINT NOT NULL DEFAULT 0,
    total_confirmed_bookings BIGINT NOT NULL DEFAULT 0,
    concession_attach_ratio DECIMAL(6, 4) NOT NULL DEFAULT 0.0000,

    standalone_qty BIGINT NOT NULL DEFAULT 0,
    combo_implied_qty BIGINT NOT NULL DEFAULT 0,
    total_component_qty BIGINT NOT NULL DEFAULT 0,
    combo_vs_single_ratio DECIMAL(8, 4) NOT NULL DEFAULT 0.0000,
    standalone_vs_combo_diff BIGINT NOT NULL DEFAULT 0,
    concession_revenue BIGINT NOT NULL DEFAULT 0,
    segment_rank INT NOT NULL DEFAULT 0,

    updated_at TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6),
    PRIMARY KEY (
        city,
        theater,
        time_slot,
        concession_id,
        item_type,
        membership_tier,
        used_voucher_flag
    ),
    KEY idx_conc_city_theater_slot (city, theater, time_slot),
    KEY idx_conc_segment_rank (membership_tier, used_voucher_flag, segment_rank)
) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS dash_booking_behavior_summary (
    metric_scope VARCHAR(32) NOT NULL,
    dimension_key VARCHAR(128) NOT NULL,
    booking_date DATE NOT NULL,

    booking_count BIGINT NOT NULL DEFAULT 0,
    total_seats BIGINT NOT NULL DEFAULT 0,
    seat_share_pct DECIMAL(6, 2) NOT NULL DEFAULT 0.00,

    lead_time_p25_hours DOUBLE NOT NULL DEFAULT 0.0,
    lead_time_p50_hours DOUBLE NOT NULL DEFAULT 0.0,
    lead_time_p75_hours DOUBLE NOT NULL DEFAULT 0.0,
    lead_time_p90_hours DOUBLE NOT NULL DEFAULT 0.0,

    updated_at TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6),
    PRIMARY KEY (metric_scope, dimension_key, booking_date),
    KEY idx_behavior_date_scope (booking_date, metric_scope)
) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS dash_payment_methods_summary (
    payment_method VARCHAR(32) NOT NULL,
    payment_status VARCHAR(32) NOT NULL,
    booking_date DATE NOT NULL,

    tx_count BIGINT NOT NULL DEFAULT 0,
    total_amount BIGINT NOT NULL DEFAULT 0,
    method_tx_share DECIMAL(6, 4) NOT NULL DEFAULT 0.0000,
    method_volume_share DECIMAL(6, 4) NOT NULL DEFAULT 0.0000,
    unsuccessful_tx_count BIGINT NOT NULL DEFAULT 0,
    unsuccessful_ratio DECIMAL(6, 4) NOT NULL DEFAULT 0.0000,

    updated_at TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6),
    PRIMARY KEY (payment_method, payment_status, booking_date),
    KEY idx_payments_date_method (booking_date, payment_method)
) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;