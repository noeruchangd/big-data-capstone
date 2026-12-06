# Local cinema website

The MySQL-only desktop website has been adapted to `feature/updated-stream`.
It includes the overview, movie library, booking records, attendance, reports,
printable tickets, and CSV export. No frontend build or deployment is required.

From `big-data-capstone`, configure the project `.env`:

```dotenv
MYSQL_HOST=127.0.0.1
MYSQL_PORT=3306
MYSQL_DATABASE=movie_ticket_db
MYSQL_USER=cinema_user
MYSQL_PASSWORD=your_database_password
```

Then run (or use your existing activated Python virtual environment):

```bash
python3 -m venv venv
venv/bin/python -m pip install -r web/requirements.txt
sudo docker compose up -d --wait mysql
venv/bin/python web/server.py
```

Open **http://127.0.0.1:8000** in a desktop browser. Stop the website with Ctrl+C.
Use `--port 8001` to select another website port.

The MySQL service uses this branch's `data/schema.sql` and `data/seed.sql` on the
first start of a new `mysql-updated-stream-data` volume. These are the project's
existing initialization files, not a separate website demo mode. Subsequent starts
preserve records. This volume is separate from the old website branch's database.
If the previous `movie-mysql` container occupies port 3306, stop that container
before starting this service; its data volume is preserved.

For an existing MySQL installation, skip Docker and point `.env` at its updated
schema. Do not rerun `data/init.py` or `data/schema.sql` against data you want to
keep: the project's initializer drops existing tables. The website itself only
creates its `attendance` table if absent; it never initializes or resets the data.
The database user needs permission to create that attendance table. Docker grants
the application user privileges on `movie_ticket_db`; its root account initially
uses the same password as `MYSQL_PASSWORD`. Environment changes do not reset
passwords inside an already initialized MySQL volume.

## Booking seats

1. Choose **New booking** or **Book tickets** from a movie card.
2. Select an existing guest, movie, city, cinema, and showtime. The showtime shows
   its date, start time, auditorium, and screen format.
3. Select 1–8 seats from the seating plan. Standard, VIP, and Couple prices come
   from the showtime's base price and surcharges. Each configured Couple seat
   counts as one seat/guest, matching the backend seed data.
4. Enter any concession amount and discount, then choose **Confirm seats**.
   The receipt includes the guest, screening details, seat labels, and prices.

Booked seats, inactive seats, and seats in an unexpired active hold are disabled.
Selecting a seat does not create a hold; seats are secured on confirmation.
Use the seating plan's refresh button to reload availability. If another booking
wins the selected seats before confirmation, the form reloads the plan and asks
you to select again. Nothing is partially booked.

Confirmation uses one MySQL transaction to create a `bookings` record, its
`booking_seats` assignments, and a `booking_analytics` record. A locked showtime
and the existing unique `(showtime_id, seat_id)` constraint prevent double booking.
Expired holds are marked expired and their seat keys released when confirming.
The website respects holds created by other parts of the system; it does not
convert someone else's active hold. Selling/scheduled status in the database
controls which showtimes accept bookings, including the project's fixed-date
seed showtimes. The website does not change those seed schedules.

Cancelling a booking updates both booking tables and releases its seat assignments
so another guest can reserve them. Checked-in bookings cannot be cancelled.
Check-in counts the whole booking exactly once. Confirmation is a local operations
flow: it does not collect or refund money through a payment provider, create
itemized concession orders, or publish a Kafka event.

## Data used by the interface

- The booking list, reports, and attendance continue to use `booking_analytics`.
  New seat bookings are mirrored there atomically. Existing transactional bookings
  without an analytics row still occupy seats, but are not listed in the analytics
  table. Older analytics-only records have no seating details.
- The form uses `users`, `movies`, `cities`, `theaters`, `auditoriums`, `showtimes`,
  and `seats`, and checks `bookings`, `booking_seats`, `seat_holds`, and `seat_hold_items`.
  Existing schema and seed files are preserved; no database reset is needed.
- Prices are in VND. Total = sum of selected seat prices + concessions − discount.
  The old `CINEMA_PRICE_MULTIPLIER` setting is unused. `booking_seats.seat_price` and
  `bookings.ticket_subtotal` preserve exact prices; the single analytics unit-price
  field stores a rounded average when seat types are mixed.
- Receipts and CSV exports include screening details, assigned seat labels, and
  exact ticket subtotals. Cancelling releases seat assignments, so cancelled records
  retain their amounts and screening details but no longer have reserved seats.
- The current Spark pipeline writes `dash_*` summaries and does not upsert raw
  events into `booking_analytics`. Those summaries remain separate. The website
  refreshes every 30 seconds while visible and idle.
- Date/city filters apply to statistics and CSV exports. The table searches the
  latest 200 matching records; aggregates and CSV cover all matching records.
  Exact booking-ID lookup can find older analytics entries. Dates use the server's
  local time; hold expiry uses the database clock.
