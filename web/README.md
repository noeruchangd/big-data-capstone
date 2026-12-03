# Local cinema website

Run these commands from `big-data-capstone`:

```bash
python3 -m venv .venv
.venv/bin/python -m pip install -r web/requirements.txt
sudo docker compose up -d --wait mysql
.venv/bin/python web/server.py
```

Open **http://127.0.0.1:8000** in a desktop browser. Stop with **Ctrl+C**.
Use `--port 8001` if port 8000 is occupied. No frontend build is required.

Set `MYSQL_HOST`, `MYSQL_PORT`, `MYSQL_DATABASE`, `MYSQL_USER`, and
`MYSQL_PASSWORD` in the project's `.env` or your shell. For the provided Docker
service use `MYSQL_HOST=127.0.0.1`, `MYSQL_PORT=3306`, and a non-root `MYSQL_USER`.
The MySQL container uses these settings to create your database and application
user. Its root account initially uses the same password as `MYSQL_PASSWORD`.

On its first start, MySQL runs `data/schema.sql` to create the empty movie and
booking tables. Records persist in the `mysql-data` Docker volume. Initialization
only runs for a new data volume; starting the container again preserves records.
Changing `.env` afterward does not change existing MySQL users or passwords.
The website opens with an empty library until you load your project's movie data.

The website uses your existing MySQL `movies` and `booking_analytics` tables.
It creates an `attendance` table if missing, so the database user needs permission
for that initial creation. All bookings, cancellations, and check-ins are stored
in MySQL. No sample records are generated. Existing tables and records are preserved.

Booking changes made through the website go directly to MySQL. Data written by
the Kafka/Spark pipeline appears on refresh; the interface refreshes every
30 seconds while visible and idle.

Check-in admits the whole booking and does not count a booking twice. Cancelled
bookings cannot check in, and checked-in bookings cannot be cancelled.

Prices display in VND using the producer's stored amount × 200 convention.
Set `CINEMA_PRICE_MULTIPLIER=1` if your database already stores VND.
The booking list shows the latest 200 matching records; statistics and CSV
exports cover all records matching the date and city filters.
