CREATE DATABASE IF NOT EXISTS movie_ticket_db;
USE movie_ticket_db;

DROP TABLE IF EXISTS booking_analytics;
DROP TABLE IF EXISTS movies;

CREATE TABLE movies (
    movie_id VARCHAR(50) PRIMARY KEY,
    title VARCHAR(255) NOT NULL,
    release_date DATE,
    rating DECIMAL(3,1),
    popularity DECIMAL(12,3),
    language VARCHAR(10),
    overview TEXT,
    rating_category VARCHAR(20),
    popularity_category VARCHAR(20),
    movie_age INT,
    CONSTRAINT chk_movies_rating
        CHECK (rating IS NULL OR (rating >= 0 AND rating <= 10)),

    CONSTRAINT chk_movies_popularity
        CHECK (popularity IS NULL OR popularity >= 0),

    CONSTRAINT chk_movies_age
        CHECK (movie_age IS NULL OR movie_age >= 0)
);

CREATE TABLE booking_analytics (
    booking_id VARCHAR(50) PRIMARY KEY,
    movie_id VARCHAR(50) NOT NULL,
    movie_name VARCHAR(255) NOT NULL,
    city VARCHAR(100) NOT NULL,
    theater VARCHAR(150) NOT NULL,

    tickets INT NOT NULL,
    ticket_price BIGINT NOT NULL,
    total_amount BIGINT NOT NULL,

    booking_status ENUM('CONFIRMED', 'CANCELLED') NOT NULL,
    booking_time TIMESTAMP NOT NULL,
    booking_date DATE NOT NULL,
    booking_hour INT NOT NULL,
    revenue_category ENUM('Low', 'Medium', 'High') NOT NULL,

    CONSTRAINT chk_booking_movies
        FOREIGN KEY (movie_id)
        REFERENCES movies(movie_id),

    CONSTRAINT chk_booking_tickets
        CHECK (tickets > 0),

    CONSTRAINT chk_booking_ticket_price
        CHECK (ticket_price >= 0),

    CONSTRAINT chk_booking_total_amount
        CHECK (total_amount >= 0),

    CONSTRAINT chk_booking_hour
        CHECK (booking_hour BETWEEN 0 AND 23)
);

CREATE TABLE concessions (
    concession_item_id VARCHAR(20) PRIMARY KEY,
    concession_item VARCHAR(200) NOT NULL,
    unit_price BIGINT NOT NULL,
    
    CONSTRAINT chk_concession_price
        CHECK (unit_price >= 0)
);

CREATE TABLE concessions_analytics (
    concession_order_id VARCHAR(50) PRIMARY KEY,
    booking_id VARCHAR(50) NOT NULL,
    concession_item_id VARCHAR(20) NOT NULL,
    concession_item VARCHAR(200) NOT NULL,

    units INT NOT NULL,
    unit_price BIGINT NOT NULL,
    total_price BIGINT NOT NULL,

    CONSTRAINT pk_concession
        FOREIGN KEY (concession_item_id)
        REFERENCES concessions(concession_item_id),
    
    CONSTRAINT chk_concession_price
        CHECK (unit_price >= 0),

    CONSTRAINT chk_concession_total_amount
        CHECK (total_price >= 0)
);

CREATE TABLE seating_reservations (
    seat_id VARCHAR(20) NOT NULL,
    room_id VARCHAR(20) NOT NULL,
    theater VARCHAR(150) NOT NULL,
    city VARCHAR(100) NOT NULL,
    book_status ENUM('AVAILABLE', 'BOOKED', 'HELD') NOT NULL,
    booking_id VARCHAR(50),
    expired_time TIMESTAMP,

    CONSTRAINT pk_seating
        PRIMARY KEY (seat_id, room_id, theater, city),
    
    CONSTRAINT fk_booking
        FOREIGN KEY (booking_id)
        REFERENCES booking_analytics(booking_id),

    CONSTRAINT chk_booking_id 
        CHECK (book_status = 'AVAILABLE' OR booking_id IS NOT NULL),

    CONSTRAINT chk_expired_time
        CHECK (book_status = 'AVAILABLE' OR 
        (expired_time IS NOT NULL AND expired_time > CURTIME())
        )
);