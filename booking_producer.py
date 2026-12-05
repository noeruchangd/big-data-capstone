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
    """
    Check whether at least one Kafka broker is reachable.
    """

    for server in [s.strip() for s in servers.split(",") if s.strip()]:

        try:
            host, port = server.rsplit(":", 1)

            with socket.create_connection(
                (host, int(port)),
                timeout=5
            ):
                return True

        except (OSError, ValueError):
            continue

    return False


if not kafka_available(KAFKA_BOOTSTRAP_SERVERS):

    raise RuntimeError(
        f"Kafka broker is not reachable at "
        f"{KAFKA_BOOTSTRAP_SERVERS}. "
        "Start Kafka first with "
        "'docker compose up -d kafka'."
    )


# ============================================================
# CREATE KAFKA PRODUCER
# ============================================================

producer = KafkaProducer(
    bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,

    value_serializer=lambda value:
        json.dumps(value).encode("utf-8")
)


# ============================================================
# MOVIE MASTER DATA
# ============================================================

movies = [

    {
        "movie_id": 1311031,
        "movie_name": "Spider-Man: Brand New Day"
    },

    {
        "movie_id": 1061474,
        "movie_name": "The Odyssey"
    },

    {
        "movie_id": 1299651,
        "movie_name": "Hoppers"
    },

    {
        "movie_id": 1242898,
        "movie_name": "Predator: Badlands"
    },

    {
        "movie_id": 1234821,
        "movie_name": "Jurassic World Rebirth"
    }

]


# ============================================================
# CITY MASTER DATA
# ============================================================

cities = [

    "Danang",
    "Hanoi",
    "Haiphong",
    "Hue",
    "HCMC"

]


# ============================================================
# THEATER MASTER DATA
# ============================================================

theaters = [

    "CGV",
    "Beta Cinema",
    "AGS Cinemas"

]

# IMPORTANT ASSUMPTION: Each theater in a city has 20 rooms (could be multiple theaters in the same chain in the same city)
# Each room has 45 seats

# ============================================================
# BOOKING STATUS
# ============================================================
# Approximately:
# 75% CONFIRMED
# 25% CANCELLED

booking_status = [

    "CONFIRMED",
    "CONFIRMED",
    "CONFIRMED",
    "CANCELLED"

]


# ============================================================
# UNIQUE BOOKING ID
# ============================================================
# Using current timestamp prevents duplicate IDs when
# the producer is restarted.

booking_id = int(datetime.now().timestamp())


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
    23: 3

}


# ============================================================
# CONCESSION MASTER DATA
# ============================================================

concessions = {
    'C011001': ['Small Popcorn', 35000],
    'C011002': ['Medium Popcorn', 50000],
    'C011003': ['Large Popcorn', 75000],
    'C012003': ['Large Caramel Popcorn', 85000],
    'C013003': ['Large Cheese Popcorn', 85000],
    'C014003': ['Large Strawberry Popcorn', 85000],
    'C015003': ['Large Rainbow Popcorn', 85000],
    'C021001': ['Small Cola', 20000],
    'C021002': ['Medium Cola', 30000],
    'C021003': ['Jumbo Cola', 40000],
    'C022001': ['Small Tea', 20000],
    'C022002': ['Medium Tea', 30000],
    'C022003': ['Jumbo Tea', 40000],
    'C023001': ['Small Juice', 30000],
    'C023002': ['Medium Juice', 40000],
    'C023003': ['Jumbo Juice', 50000],
    'C031001': ['Chocolate Bar', 30000],
    'C032001': ['Candy Bar', 30000],
    'C033001': ['Granola Bar', 20000]
}


# ============================================================
# START PRODUCER
# ============================================================

print("=" * 60)
print("MOVIE TICKET KAFKA PRODUCER")
print("=" * 60)

print(f"Kafka Server : {KAFKA_BOOTSTRAP_SERVERS}")
print(f"Kafka Topic  : {BOOKING_TOPIC}")
print("Status       : RUNNING")
print("")

print("Generating realistic booking events...")
print("Booking hours: 09:00 AM - 11:59 PM")
print("Peak hours   : 06:00 PM - 09:00 PM")
print("")

print("Press CTRL + C to stop.")
print("=" * 60)


# ============================================================
# CONTINUOUS EVENT GENERATION
# ============================================================

try:

    while True:

        booking_id += 1
        movie = random.choice(movies)
        city = random.choice(cities)
        theater = random.choice(theaters)
        tickets = random.randint(1, 5)
        ticket_price = random.choice([150, 180, 200, 250, 300])
        total_amount = tickets * ticket_price

        booking_hour = random.choices(
            list(hour_weights.keys()),
            weights=list(hour_weights.values()),
            k=1
        )[0]

        booking_minute = random.randint(0, 59)
        booking_second = random.randint(0, 59)
        booking_microsecond = random.randint(0, 999999)

        now = datetime.now()

        booking_time = now.replace(
            hour=booking_hour,
            minute=booking_minute,
            second=booking_second,
            microsecond=booking_microsecond
        )

        status = random.choice(booking_status)

        concession_ids = []
        concession_names = []
        concession_unit_prices = []
        concession_units = []
        concession_totals = []
        concession_status = random.randint(0, 1)
        while concession_status == 1:
            # Fetch a new concession.
            concession_id = random.choice(list(concessions.keys()))
            while concession_id in concession_ids:
                concession_id = random.choice(list(concessions.keys()))
            concession_name = concessions[concession_id][0]
            concession_unit_price = concessions[concession_id][1]
            units = random.randint(0, 5)
            concession_total_amount = concession_unit_price * units
            # Append concession.
            concession_ids.append(concession_id)
            concession_names.append(concession_name)
            concession_unit_prices.append(concession_unit_price)
            concession_units.append(unit)
            concession_totals.append(concession_total_amount)
            # 50% of another concession - up to 5. Simulating the decreasing frequency of larger orders.
            concession_status = random.randint(0, 1)
            if len(concession_ids) >= 5:
                concession_status = 0

        theater_id = random.ranint(1, 20)

        seat_id = []
        while len(seat_id) < tickets:
            temp = random.ranint(1, 45)
            seat_id.append(temp)

        event = {
            "booking_id": f"B{booking_id}",
            "movie_id": movie["movie_id"],
            "movie_name": movie["movie_name"],
            "city": city,
            "theater": theater,
            "theater_id": theater_id,
            "seat_id": seat_id,
            "tickets": tickets,
            "ticket_price": ticket_price,
            "total_amount": total_amount,
            "booking_status": status,
            "concession_id": concession_ids,
            "concession_name": concession_names,
            'concession_unit_price': concession_unit_prices,
            'concession_unit': concession_units,
            'concession_total': concession_totals,
            "booking_time": booking_time.isoformat()
        }

        producer.send(BOOKING_TOPIC, value=event)
        producer.flush()

        log = f"{event['booking_id']} | " \
            f"{event['movie_name']} | " \
            f"{event['city']} | " \
            f"{event['theater']} | " \
            f"no. {event['theater_id']} | " \
            f"in {event['seat_id']} | " \
            f"{event['tickets']} tickets | " \
            f"{event['total_amount'] *200} VNĐ | " \
            f"{event['booking_status']} | " \
            'concessions' \
            f"{event['concession_id']} | " \
            f"{event['concession_name']} | " \
            f"{event['concession_unit_price']} | " \
            f"{event['concession_unit']} | " \
            f"{event['concession_total']} | " \
            f"{event['booking_time']}"
            
        
        print(log)

        # with open("booking_logs.txt", "a", encoding="utf-8") as f:
        #     f.write(log + "\n")

        time.sleep(2)

except KeyboardInterrupt:

    print("\n")
    print("Stopping Kafka producer...")

finally:

    producer.close()
    print("Kafka producer stopped.")