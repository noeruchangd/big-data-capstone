import json
import os
import random
import socket
import time
from datetime import datetime, timedelta
from data.sql_cursor import MySQLDatabase
from dotenv import load_dotenv
import pandas as pd

load_dotenv()

_REQUIRED_ENV_VARS = [
    "KAFKA_BOOTSTRAP_SERVERS",
    "MYSQL_HOST",
    "MYSQL_PORT",
    "MYSQL_DATABASE",
    "MYSQL_USER",
    "MYSQL_PASSWORD",
]


def _validate_env():
    missing = [k for k in _REQUIRED_ENV_VARS if not os.environ.get(k)]
    if missing:
        raise RuntimeError(f"Missing required environment variables: {', '.join(missing)}")


_validate_env()

from kafka import KafkaProducer

# ============================================================
# MYSQL CONFIGURATION
# ============================================================

cursor = MySQLDatabase()
# Simply use cursor.query()

# ============================================================
# KAFKA CONFIGURATION
# ============================================================

KAFKA_BOOTSTRAP_SERVERS = os.getenv(
    "KAFKA_BOOTSTRAP_SERVERS",
    "127.0.0.1:9092"
)

BOOKING_TOPIC = os.getenv(
    "BOOKING_TOPIC",
    "booking_events"
)

# ============================================================
# SEAT POOL AND CONFLICT INJECTION CONFIGURATION
# ============================================================

_seat_pool_raw = os.getenv("SEAT_POOL_SIZE", "10")
try:
    SEAT_POOL_SIZE = int(_seat_pool_raw)
except ValueError:
    raise ValueError(
        f"SEAT_POOL_SIZE must be a positive integer, got: {_seat_pool_raw!r}"
    )
if SEAT_POOL_SIZE <= 0:
    raise ValueError(
        f"SEAT_POOL_SIZE must be a positive integer, got: {SEAT_POOL_SIZE}"
    )

_conflict_rate_raw = os.getenv("CONFLICT_INJECTION_RATE", "0.15")
try:
    CONFLICT_INJECTION_RATE = float(_conflict_rate_raw)
except ValueError:
    raise ValueError(
        f"CONFLICT_INJECTION_RATE must be a float in [0.0, 1.0], got: {_conflict_rate_raw!r}"
    )
if not (0.0 <= CONFLICT_INJECTION_RATE <= 1.0):
    raise ValueError(
        f"CONFLICT_INJECTION_RATE must be in [0.0, 1.0], got: {CONFLICT_INJECTION_RATE}"
    )

def _validate_booking(hold_id: int) -> bool:
    held_records = cursor.query("SELECT status, expires_at FROM seat_holds WHERE hold_id=%s", (hold_id,))

    if not held_records:
        print(f"hold_id={hold_id} not found!")
        return False

    held_record = held_records[0]
    if held_record["status"] != "ACTIVE" or held_record["expires_at"] < datetime.now():
        cursor.query("UPDATE seat_holds SET status='EXPIRED' WHERE hold_id=%s", (hold_id,), write=True)
        print(f"hold_id={hold_id} expired!")
        return False

    n_held_seats = cursor.query("SELECT hold_item_id FROM seat_hold_items WHERE hold_id=%s", (hold_id,))

    if not n_held_seats:
        cursor.query("UPDATE seat_holds SET status='EXPIRED' WHERE hold_id=%s", (hold_id,), write=True)
        print(f"hold_id={hold_id} has no seats!")
        return False

    return True



# ============================================================
# CHECK KAFKA AVAILABILITY
# ============================================================

def kafka_available(servers: str) -> bool:
    """Check whether at least one Kafka broker is reachable."""
    for server in [s.strip() for s in servers.split(",") if s.strip()]:
        try:
            host, port = server.rsplit(":", 1)
            with socket.create_connection((host, int(port)), timeout=5):
                return True
        except (OSError, ValueError):
            continue
    return False


if not kafka_available(KAFKA_BOOTSTRAP_SERVERS):
    raise RuntimeError(
        f"Kafka broker is not reachable at {KAFKA_BOOTSTRAP_SERVERS}. "
        "Start Kafka first with 'docker compose up -d kafka'."
    )


# ============================================================
# CREATE KAFKA PRODUCER
# ============================================================

producer = KafkaProducer(
    bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
    value_serializer=lambda value: json.dumps(value, ensure_ascii=False).encode("utf-8"),
)


# ============================================================
# MOVIE MASTER DATA
# ============================================================

movies = cursor.query("SELECT movie_id, title AS movie_name FROM movies")
locations = cursor.query("SELECT c.city_name AS city, th.name AS theater FROM cities c JOIN theaters th ON c.city_id=th.city_id")

ticket_prices_vnd = [105000, 115000, 125000, 135000, 145000, 150000, 160000]
df_concessions = pd.DataFrame(cursor.query("SELECT * FROM concessions")).set_index("concession_id")
payment_methods = ['VNPAY', 'MOMO', 'ZALOPAY', 'DOMESTIC_CARD', 'INTERNATIONAL_CARD', 'BANK_TRANSFER']
booking_statuses = [
    "CONFIRMED",
    "CONFIRMED",
    "CONFIRMED",
    "CANCELLED",
]


# ============================================================
# UNIQUE BOOKING ID
# ============================================================
# Using current timestamp prevents duplicate IDs when
# the producer is restarted.

booking_seq = int(datetime.now().timestamp())

# ============================================================
# REALISTIC BOOKING HOUR DISTRIBUTION
# ============================================================
# Movie bookings are more common during evening/night hours.

hour_weights = {
    9: 2,
    10: 3,
    11: 4,
    12: 5,
    13: 5,
    14: 4,
    15: 3,
    16: 3,
    17: 5,
    18: 7,
    19: 9,
    20: 10,
    21: 9,
    22: 6,
    23: 3,
}


def get_revenue_category(amount: int) -> str:
    if amount >= 500000:
        return "High"
    if amount >= 200000:
        return "Medium"
    return "Low"


def _derive_showtime_id(movie_id: str, booking_date: str, booking_hour: int) -> str:
    """Return a deterministic showtime ID for a given movie, date, and hour.

    Format: ST_{movie_id}_{booking_date_no_dashes}_{booking_hour}

    Example:
        _derive_showtime_id("MOV_VN2_2026", "2026-01-15", 19)
        → "ST_MOV_VN2_2026_20260115_19"
    """
    # date_no_dashes = booking_date.replace("-", "")
    # return f"ST_{movie_id}_{date_no_dashes}_{booking_hour}"
    return random.randint(1, 6)


def _draw_seat_ids(n_tickets: int, showtime_id: int) -> list[int]:
    """Return a list of distinct seat IDs sampled without replacement.

    Draws ``min(n_tickets, seat_pool_size)`` unique integers from
    ``[1, seat_pool_size]`` (inclusive on both ends).  When
    ``n_tickets`` exceeds ``seat_pool_size`` the draw is capped at
    ``seat_pool_size`` so the pool is never over-drawn.
    """
    available_seats = cursor.query("SELECT seat_id FROM showtime_seats WHERE showtime_id=%s", (showtime_id,))
    draw_count = min(n_tickets, len(available_seats))
    available_seats_as_list = pd.DataFrame(available_seats).seat_id.to_list()
    return random.sample(available_seats_as_list, draw_count)


def _maybe_inject_conflict(
    recent_events: dict,
    showtime_id: str,
    seat_pool_size: int,
    injection_rate: float,
) -> "dict | None":
    """Probabilistically return a conflict override dict, or None.

    With probability *injection_rate* the function looks up the most
    recently emitted event for *showtime_id* in *recent_events* and
    picks between 1 and all of that event's seat IDs to reuse as
    overlapping seats.  The returned dict contains only the three
    fields that must be overridden on the new event::

        {"showtime_id": ..., "seat_ids": [...], "tickets": N}

    Returns ``None`` in every other case:
    - the random roll does not trigger (probability 1 - injection_rate)
    - no prior event exists in *recent_events* for *showtime_id*
    """

    if random.random() <= injection_rate:
        return None

    cached = recent_events.get(showtime_id)
    if cached is None:
        return None

    cached_seat_ids = cached["seat_ids"]
    # k = random.randint(1, len(cached_seat_ids))
    k = min(len(cached_seat_ids), random.randint(1, 8))
    overlapping_seats = random.sample(cached_seat_ids, k)

    return {
        "showtime_id": showtime_id,
        "seat_ids": overlapping_seats,
        "tickets": len(overlapping_seats),
    }


# ============================================================
# START PRODUCER
# ============================================================

print("=" * 60)
print("MOVIE TICKET KAFKA PRODUCER (movie_ticket_db)")
print("=" * 60)
print(f"Kafka Server : {KAFKA_BOOTSTRAP_SERVERS}")
print(f"Kafka Topic  : {BOOKING_TOPIC}")
print("Status       : RUNNING")
print("")
print("Generating realistic booking events...")
print("Booking hours: 09:00 AM - 11:59 PM")
print("Peak hours   : 06:00 PM - 09:00 PM")
print("Max seats    : 8 per booking")
print("")
print("Press CTRL + C to stop.")
print("=" * 60)


# ============================================================
# CONTINUOUS EVENT GENERATION
# ============================================================

# Cache of the most recently emitted (non-conflict) event per showtime.
# Used by _maybe_inject_conflict to pick overlapping seats.
recent_events: dict[str, dict] = {}

try:
    while True:
        time.sleep(5)
        booking_seq += 1
        booking_id = f"BK_{datetime.now().strftime('%Y%m%d')}_{booking_seq}"

        movie = random.choice(movies)
        location = random.choice(locations)
        city = location["city"]
        theater = location["theater"]

        tickets = random.randint(1, 8)
        ticket_price = 90_000
        ticket_subtotal = tickets * ticket_price

        n_concessions = random.randint(1, 8)
        concessions_ids = random.choices(df_concessions.index, k=n_concessions)
        concession_amount = int(df_concessions.loc[concessions_ids]["price"].sum())
        
        discount_amount = 0
        total_amount = max(0, ticket_subtotal + concession_amount - discount_amount)

        payment_method = random.choice(payment_methods)

        booking_hour = random.choices(
            list(hour_weights.keys()),
            weights=list(hour_weights.values()),
            k=1,
        )[0]

        now = datetime.now()
        booking_time = now.replace(
            hour=booking_hour,
            minute=random.randint(0, 59),
            second=random.randint(0, 59),
            microsecond=random.randint(0, 999999),
        )

        status = random.choice(booking_statuses)
        revenue_category = get_revenue_category(total_amount)

        

        event = {
            "booking_id": booking_id,
            "movie_id": movie["movie_id"],
            "movie_name": movie["movie_name"],
            "city": city,
            "theater": theater,
            "tickets": tickets,
            "ticket_price": ticket_price,
            "concession_amount": concession_amount,
            "discount_amount": discount_amount,
            "total_amount": total_amount,
            "booking_status": status,
            "booking_time": booking_time.isoformat(),
            "booking_date": booking_time.strftime("%Y-%m-%d"),
            "booking_hour": booking_hour,
            "revenue_category": revenue_category,
            "showtime_id": None,
            "seat_ids": None
        }

        # --- Seat assignment fields ---
        booking_date_str = booking_time.strftime("%Y-%m-%d")
        showtime_id = _derive_showtime_id(
            movie["movie_id"], booking_date_str, booking_hour
        )
        seat_ids = _draw_seat_ids(tickets, showtime_id)
        event["showtime_id"] = showtime_id
        event["seat_ids"] = seat_ids
        user_id = random.randint(1, 10)
        # TODO: event["user_id"]

        # --- Conflict injection ---
        is_conflict = False
        conflict_override = _maybe_inject_conflict(
            recent_events, showtime_id, SEAT_POOL_SIZE, CONFLICT_INJECTION_RATE
        )
        if conflict_override is not None:
            is_conflict = True
            event.update(conflict_override)
            # tickets count must reflect the override 
            event["tickets"] = conflict_override["tickets"]
            print(
                f"[CONFLICT] booking_id={event['booking_id']} | "
                f"showtime_id={conflict_override['showtime_id']} | "
                f"overlapping_seat_ids={conflict_override['seat_ids']}"
            )

        # Update cache only on non-conflict emissions 
        if not is_conflict:
            recent_events[showtime_id] = event

        # DATABASE

        # Handling conflict
        t_hold_start = datetime.now() - timedelta(minutes=random.randint(1, 3))
        t_hold_expired = t_hold_start + timedelta(minutes=5)
        hold_id = cursor.query("INSERT INTO seat_holds(user_id, showtime_id, hold_started_at, expires_at, status) VALUES(%s, %s, %s, %s, %s)",
                     (user_id, showtime_id, t_hold_start, t_hold_expired, "ACTIVE"), write=True)

        seat_ids = event["seat_ids"][:]
        print(f"All seats: {seat_ids}")
        for seat_id in seat_ids:
            held_seat = cursor.hold_seat(hold_id, showtime_id, seat_id)
            if held_seat != True:
                # print(f"Seat {seat_id} discard. Error: {held_seat}")                
                event["seat_ids"].remove(seat_id)

        seat_ids = event["seat_ids"]
        event["tickets"] = len(seat_ids)

        # Adding transactions
        print(f"Seat hold: {hold_id} | Seats: {seat_ids} | Showtime: {showtime_id}")
        if not _validate_booking(hold_id):
            continue

        cursor.query("INSERT INTO bookings(booking_id, user_id, showtime_id, hold_id, ticket_subtotal, concession_subtotal, discount_amount, total_amount, booking_status) VALUES(%s, %s, %s, %s, %s, %s, %s, %s, %s)",
                     (booking_id, user_id, showtime_id, hold_id, ticket_subtotal, concession_amount, discount_amount, total_amount, 'CONFIRMED',),
                     write=True
                     )

        for seat_id in seat_ids:
            cursor.query("INSERT INTO booking_seats(booking_id, showtime_id, seat_id, seat_price) VALUES(%s, %s, %s, %s)",
                        (booking_id, showtime_id, seat_id, 90_000),
                        write=True
                        )

        for concession_id in concessions_ids:
            concession_qty = sum([1 for c in concessions_ids if c == concession_id])
            cursor.query("INSERT INTO booking_concessions(booking_id, concession_id, quantity) VALUES(%s, %s, %s)",
                        (booking_id, int(concession_id), concession_qty), 
                        write=True
                        )

        cursor.query("INSERT INTO payments(booking_id, payment_method, amount, transaction_ref, status) VALUES(%s, %s, %s, %s, %s)",
                    (booking_id, payment_method, total_amount, booking_seq, "SUCCESS"),
                    write=True
                    )

        cursor.query("""INSERT INTO booking_analytics(
        booking_id, movie_id, movie_name, city, theater, 
        tickets, ticket_price, concession_amount, discount_amount, total_amount,
        booking_status, booking_time, booking_date, booking_hour, revenue_category) 
        VALUES(%s, %s, %s, %s, %s,
        %s, %s, %s, %s, %s,
        %s, %s, %s, %s, %s)""",
                    tuple(list(event.values())[:-2]),
                    write=True
                    )

        producer.send(BOOKING_TOPIC, value=event)
        producer.flush()

        log = (
            f"{event['booking_id']} | "
            f"{event['movie_name']} | "
            f"{event['city']} | "
            f"{event['theater']} | "
            f"{event['tickets']} seats | "
            f"{event['total_amount']:,} VNĐ | "
            f"{event['booking_status']} | "
            f"{event['booking_time']}"
        )
        print(log)

except KeyboardInterrupt:
    print("\n")
    print("Stopping Kafka producer...")

finally:
    producer.close()
    print("Kafka producer stopped.")