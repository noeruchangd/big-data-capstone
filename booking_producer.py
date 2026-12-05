import json
import os
import random
import socket
import time
from datetime import datetime

from kafka import KafkaProducer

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

movies = [
    {
        "movie_id": "MOV_VN2_2026",
        "movie_name": "Violent Night 2",
    },
    {
        "movie_id": "MOV_ODYSSEY_2026",
        "movie_name": "The Odyssey",
    },
    {
        "movie_id": "MOV_SMBND_2026",
        "movie_name": "Spider-Man: Brand New Day",
    },
]

locations = [
    {
        "city": "Hà Nội",
        "theaters": [
            "CGV Hà Nội Centerpoint",
            "CGV Vincom Bà Triệu",
        ],
    },
    {
        "city": "TP. Hồ Chí Minh",
        "theaters": [
            "CGV Vincom Landmark 81",
        ],
    },
    {
        "city": "Đà Nẵng",
        "theaters": [
            "CGV Vincom Đà Nẵng",
        ],
    },
]

ticket_prices_vnd = [105000, 115000, 125000, 135000, 145000, 150000, 160000]
concession_prices_vnd = [0, 0, 95000, 135000]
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

try:
    while True:
        booking_seq += 1
        booking_id = f"BK_{datetime.now().strftime('%Y%m%d')}_{booking_seq}"

        movie = random.choice(movies)
        location = random.choice(locations)
        city = location["city"]
        theater = random.choice(location["theaters"])

        tickets = random.randint(1, 8)
        ticket_price = random.choice(ticket_prices_vnd)
        ticket_subtotal = tickets * ticket_price

        concession_amount = random.choice(concession_prices_vnd)
        discount_amount = 40000 if (ticket_subtotal + concession_amount) >= 200000 and random.random() < 0.3 else 0
        total_amount = max(0, ticket_subtotal + concession_amount - discount_amount)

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
        }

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

        time.sleep(10)

except KeyboardInterrupt:
    print("\n")
    print("Stopping Kafka producer...")

finally:
    producer.close()
    print("Kafka producer stopped.")