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

## Data used by the interface

- Records and reports use `booking_analytics`, plus the website's MySQL
  `attendance` table. City/theater options come from `cities` and active `theaters`.
- Prices are already in **VND** on this branch. No multiplier is applied;
  the old `CINEMA_PRICE_MULTIPLIER` setting is no longer used.
- New records accept 1–8 tickets for `NOW_SHOWING` movies. Prices are obtained from
  scheduled/selling showtimes, including VIP and couple surcharges. Concessions
  and discounts are whole VND amounts; total = tickets × price + concessions − discount.
- Creating a booking preserves the original website behavior: it records a
  confirmed `booking_analytics` row. It does not create a transactional `bookings`
  row, reserve seats/holds, collect payment, or publish an event to Kafka.
- The expanded transactional tables (`bookings`, `booking_seats`, `payments`, etc.)
  and the `dash_*` summaries remain managed by the existing project. They are not
  combined with `booking_analytics` or reset by this website.
- The current Spark pipeline writes `dash_*` summaries; it does not upsert raw
  events into `booking_analytics`. The website displays updates made to its source
  tables, not every Kafka event. It refreshes every 30 seconds while visible and idle.
- Check-in admits the whole record exactly once. Cancelled records cannot check in;
  checked-in records cannot be cancelled.
- Date/city filters apply to statistics and CSV exports. The table searches the
  latest 200 matching records; aggregates and CSV cover all matching records.
  Exact booking-ID lookup can find older entries. Dates use the server's local time.
