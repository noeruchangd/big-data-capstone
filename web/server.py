"""Local cinema website and JSON API backed by MySQL."""
from __future__ import annotations

import argparse
import csv
import io
import json
import logging
import os
from pathlib import Path
import threading
from datetime import date, datetime, timedelta
from decimal import Decimal
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlsplit
from uuid import uuid4

ROOT = Path(__file__).resolve().parent
PROJECT = ROOT.parent


class ValidationError(Exception):
    pass


def load_env(path: Path):
    """Read the project's simple KEY=value .env without overriding the shell."""
    if path.exists():
        for line in path.read_text(encoding="utf-8-sig").splitlines():
            line = line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            key, value = line.removeprefix("export ").split("=", 1)
            value = value.strip()
            if len(value) >= 2 and value[0] == value[-1] and value[0] in "\"'":
                value = value[1:-1]
            else:
                value = value.split(" #", 1)[0].strip()
            os.environ.setdefault(key.strip(), value)


def json_default(value):
    if isinstance(value, (date, datetime)):
        return value.isoformat()
    if isinstance(value, Decimal):
        return float(value)
    raise TypeError(type(value).__name__)


class Store:
    def __init__(self):
        self.lock = threading.Lock()
        self.query("SELECT movie_id FROM movies LIMIT 1")
        self.query("SELECT concession_amount, discount_amount FROM booking_analytics LIMIT 1")
        self.locations()
        self.ticket_prices()
        self.query("""CREATE TABLE IF NOT EXISTS attendance (
            booking_id VARCHAR(50) PRIMARY KEY,
            checked_in_at DATETIME(6) NOT NULL
        ) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci""", write=True)

    def connection(self):
        try:
            import mysql.connector
        except ImportError as exc:
            raise RuntimeError("Install dependencies: python3 -m pip install -r web/requirements.txt") from exc
        required = ("MYSQL_HOST", "MYSQL_DATABASE", "MYSQL_USER", "MYSQL_PASSWORD")
        missing = [k for k in required if k not in os.environ]
        if missing:
            raise RuntimeError("Set these .env variables: " + ", ".join(missing))
        return mysql.connector.connect(
            host=os.environ["MYSQL_HOST"], port=int(os.getenv("MYSQL_PORT", "3306")),
            database=os.environ["MYSQL_DATABASE"], user=os.environ["MYSQL_USER"],
            password=os.environ["MYSQL_PASSWORD"], connection_timeout=5,
            charset="utf8mb4", collation="utf8mb4_unicode_ci",
        )

    def query(self, sql, params=(), write=False):
        conn = self.connection()
        cursor = None
        try:
            cursor = conn.cursor(dictionary=True)
            cursor.execute(sql, params)
            if write:
                conn.commit()
                return cursor.rowcount
            return [dict(row) for row in cursor.fetchall()]
        finally:
            if cursor:
                cursor.close()
            conn.close()

    @staticmethod
    def revenue_category(amount):
        return "Low" if amount < 200000 else "Medium" if amount < 500000 else "High"

    def locations(self):
        return self.query("""SELECT c.city_name AS city, t.name AS theater
            FROM theaters t JOIN cities c ON c.city_id=t.city_id
            WHERE t.is_active=TRUE ORDER BY c.city_name, t.name""")

    def ticket_prices(self):
        rows = self.query("""SELECT base_ticket_price AS price FROM showtimes
            WHERE status IN ('SELLING', 'SCHEDULED')
            UNION SELECT base_ticket_price+vip_surcharge FROM showtimes
            WHERE status IN ('SELLING', 'SCHEDULED')
            UNION SELECT base_ticket_price+couple_surcharge FROM showtimes
            WHERE status IN ('SELLING', 'SCHEDULED') ORDER BY price""")
        return [int(row["price"]) for row in rows]

    def filters(self, params):
        period = params.get("period", ["today"])[0]
        if period not in ("today", "7d", "30d", "all"):
            raise ValidationError("Choose a valid date range.")
        city = params.get("city", [""])[0]
        clauses, values = ["1=1"], []
        if period != "all":
            days = {"today": 1, "7d": 7, "30d": 30}[period]
            clauses.extend(["booking_date >= %s", "booking_date <= %s"])
            values.extend([(date.today() - timedelta(days=days - 1)).isoformat(), date.today().isoformat()])
        if city:
            clauses.append("city = %s")
            values.append(city)
        return " AND ".join(clauses), values

    def state(self, params):
        where, values = self.filters(params)
        stats = self.query(f"""SELECT COUNT(*) AS bookings,
            COALESCE(SUM(CASE WHEN booking_status='CONFIRMED' THEN tickets ELSE 0 END),0) AS tickets,
            COALESCE(SUM(CASE WHEN booking_status='CONFIRMED' THEN total_amount ELSE 0 END),0) AS revenue,
            COALESCE(SUM(CASE WHEN booking_status='CONFIRMED' THEN concession_amount ELSE 0 END),0) AS concessions,
            COALESCE(SUM(CASE WHEN booking_status='CONFIRMED' THEN discount_amount ELSE 0 END),0) AS discounts,
            COALESCE(SUM(CASE WHEN booking_status='CANCELLED' THEN 1 ELSE 0 END),0) AS cancelled,
            COALESCE(SUM(CASE WHEN booking_status='CONFIRMED' AND a.checked_in_at IS NOT NULL THEN tickets ELSE 0 END),0) AS checked_in
            FROM booking_analytics b LEFT JOIN attendance a ON a.booking_id=b.booking_id
            WHERE {where}""", values)[0]
        rows = self.query(f"""SELECT b.*, a.checked_in_at FROM booking_analytics b
            LEFT JOIN attendance a ON a.booking_id=b.booking_id WHERE {where}
            ORDER BY b.booking_time DESC, b.booking_id DESC LIMIT 200""", values)
        daily = self.query(f"""SELECT booking_date AS day,
            SUM(CASE WHEN booking_status='CONFIRMED' THEN tickets ELSE 0 END) AS tickets,
            SUM(CASE WHEN booking_status='CONFIRMED' THEN total_amount ELSE 0 END) AS revenue
            FROM booking_analytics WHERE {where} GROUP BY booking_date ORDER BY booking_date""", values)
        hourly = self.query(f"SELECT booking_hour AS hour, SUM(tickets) AS tickets FROM booking_analytics WHERE {where} AND booking_status='CONFIRMED' GROUP BY booking_hour ORDER BY booking_hour", values)
        popular = self.query(f"""SELECT movie_id, movie_name, SUM(tickets) AS tickets, SUM(total_amount) AS revenue
            FROM booking_analytics WHERE {where} AND booking_status='CONFIRMED'
            GROUP BY movie_id, movie_name ORDER BY tickets DESC LIMIT 5""", values)
        cities = self.query(f"SELECT city, SUM(tickets) AS tickets, SUM(total_amount) AS revenue FROM booking_analytics WHERE {where} AND booking_status='CONFIRMED' GROUP BY city ORDER BY tickets DESC", values)
        options = self.query("SELECT DISTINCT city FROM booking_analytics ORDER BY city")
        locations = self.locations()
        return dict(stats=stats, bookings=rows, daily=daily, hourly=hourly, popular=popular,
                    cities=cities, city_options=sorted({r["city"] for r in locations + options}),
                    locations=locations, ticket_prices=self.ticket_prices(),
                    movies=self.query("SELECT * FROM movies ORDER BY title"),
                    updated_at=datetime.now().isoformat(),
                    recent_limit=200)

    def create_booking(self, data):
        movie_id, city, theater = (str(data.get(k, "")) for k in ("movie_id", "city", "theater"))
        if not any(r["city"] == city and r["theater"] == theater for r in self.locations()):
            raise ValidationError("Choose a city and cinema from the list.")
        tickets, price = data.get("tickets"), data.get("ticket_price")
        if type(tickets) is not int or not 1 <= tickets <= 8:
            raise ValidationError("Choose between 1 and 8 tickets.")
        if type(price) is not int or price not in self.ticket_prices():
            raise ValidationError("Choose a valid ticket price.")
        concessions = data.get("concession_amount", 0)
        discount = data.get("discount_amount", 0)
        if any(type(value) is not int or not 0 <= value <= 1000000000 for value in (concessions, discount)):
            raise ValidationError("Concessions and discount must be non-negative whole VND amounts up to 1,000,000,000.")
        movie = self.query("SELECT movie_id, title FROM movies WHERE movie_id = %s AND status='NOW_SHOWING'", (movie_id,))
        if not movie:
            raise ValidationError("This movie is no longer available. Refresh and try again.")
        now, booking_id = datetime.now(), "WEB-" + uuid4().hex[:12].upper()
        gross = tickets * price + concessions
        if discount > gross:
            raise ValidationError("Discount cannot exceed the ticket and concession total.")
        total = gross - discount
        self.query("""INSERT INTO booking_analytics (booking_id, movie_id, movie_name, city, theater,
            tickets, ticket_price, concession_amount, discount_amount, total_amount,
            booking_status, booking_time, booking_date, booking_hour, revenue_category)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)""", (
            booking_id, movie_id, movie[0]["title"], city, theater, tickets, price, concessions, discount, total,
            "CONFIRMED", now, now.date(), now.hour,
            self.revenue_category(total)), write=True)
        return self.get_booking(booking_id)

    def get_booking(self, booking_id):
        rows = self.query("""SELECT b.*, a.checked_in_at FROM booking_analytics b
            LEFT JOIN attendance a ON a.booking_id=b.booking_id WHERE b.booking_id = %s""", (booking_id,))
        if not rows:
            raise ValidationError("Booking not found. Check the booking ID.")
        return rows[0]

    def mutate_booking(self, booking_id, action):
        with self.lock:
            row = self.get_booking(booking_id)
            if action == "check-in":
                if row["booking_status"] != "CONFIRMED":
                    raise ValidationError("Cancelled bookings cannot be checked in.")
                self.query("INSERT IGNORE INTO attendance (booking_id, checked_in_at) VALUES (%s, %s)",
                           (booking_id, datetime.now()), write=True)
            elif action == "cancel":
                if row["checked_in_at"]:
                    raise ValidationError("A checked-in booking cannot be cancelled.")
                self.query("UPDATE booking_analytics SET booking_status='CANCELLED' WHERE booking_id=%s", (booking_id,), write=True)
            else:
                raise ValidationError("Unknown booking action.")
            return self.get_booking(booking_id)

    def export(self, params):
        where, values = self.filters(params)
        rows = self.query(f"""SELECT b.*, a.checked_in_at FROM booking_analytics b
            LEFT JOIN attendance a ON a.booking_id=b.booking_id WHERE {where}
            ORDER BY b.booking_time DESC""", values)
        output = io.StringIO(newline="")
        fields = ["booking_id", "movie_name", "city", "theater", "tickets", "ticket_price_vnd", "concession_amount_vnd", "discount_amount_vnd", "total_amount_vnd", "booking_status", "booking_time", "checked_in_at"]
        writer = csv.DictWriter(output, fieldnames=fields)
        writer.writeheader()
        for row in rows:
            for name in ("ticket_price", "concession_amount", "discount_amount", "total_amount"):
                row[name + "_vnd"] = int(row[name])
            # Spreadsheet programs interpret cells starting with these characters as formulas.
            safe = {k: ("'" + str(row[k]) if str(row.get(k, "")).startswith(("=", "+", "-", "@")) else row.get(k, "")) for k in fields}
            writer.writerow(safe)
        return output.getvalue().encode("utf-8-sig")


class Handler(BaseHTTPRequestHandler):
    server_version = "Frame/1.0"

    def reply(self, status, body, content_type="application/json; charset=utf-8", extra=None):
        if not isinstance(body, bytes):
            body = json.dumps(body, default=json_default).encode()
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.send_header("X-Content-Type-Options", "nosniff")
        self.send_header("X-Frame-Options", "DENY")
        self.send_header("Content-Security-Policy", "default-src 'self'; style-src 'self' 'unsafe-inline'; img-src 'self' data:; script-src 'self'; base-uri 'none'; frame-ancestors 'none'")
        for key, value in (extra or {}).items():
            self.send_header(key, value)
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        path = urlsplit(self.path)
        try:
            if path.path == "/api/state":
                return self.reply(200, self.server.store.state(parse_qs(path.query)))
            if path.path == "/api/export":
                return self.reply(200, self.server.store.export(parse_qs(path.query)), "text/csv; charset=utf-8",
                                  {"Content-Disposition": 'attachment; filename="cinema-bookings.csv"'})
            if path.path.startswith("/api/bookings/"):
                return self.reply(200, self.server.store.get_booking(path.path.split("/")[-1]))
            assets = {"/": ("index.html", "text/html"), "/app.js": ("app.js", "text/javascript"),
                      "/style.css": ("style.css", "text/css"), "/art.svg": ("art.svg", "image/svg+xml"),
                      "/favicon.svg": ("favicon.svg", "image/svg+xml")}
            if path.path not in assets:
                return self.reply(404, {"error": "Not found"})
            filename, content_type = assets[path.path]
            self.reply(200, (ROOT / "static" / filename).read_bytes(), content_type + "; charset=utf-8")
        except ValidationError as exc:
            self.reply(400, {"error": str(exc)})
        except Exception:
            logging.exception("Request failed")
            self.reply(503, {"error": "The data source is unavailable. Check the server terminal and try again."})

    def do_POST(self):
        # The app uses JSON and no CORS. Reject foreign origins and DNS-rebinding hosts.
        host = self.headers.get("Host", "")
        origin = self.headers.get("Origin")
        if host.split(":")[0] not in ("localhost", "127.0.0.1", "[::1]") or (origin and origin != f"http://{host}"):
            return self.reply(403, {"error": "Use the local application to make changes."})
        try:
            length = int(self.headers.get("Content-Length", "0"))
            if length < 0 or length > 8192:
                return self.reply(413, {"error": "Request is too large."})
            if self.headers.get_content_type() != "application/json":
                return self.reply(415, {"error": "Send JSON request data."})
            data = json.loads(self.rfile.read(length) or b"{}")
            if not isinstance(data, dict):
                raise ValidationError("Expected a JSON object.")
            path = urlsplit(self.path).path
            if path == "/api/bookings":
                return self.reply(201, self.server.store.create_booking(data))
            parts = path.strip("/").split("/")
            if len(parts) == 4 and parts[:2] == ["api", "bookings"]:
                return self.reply(200, self.server.store.mutate_booking(parts[2], parts[3]))
            self.reply(404, {"error": "Not found"})
        except (ValidationError, ValueError, TypeError) as exc:
            self.reply(400, {"error": str(exc)})
        except Exception:
            logging.exception("Booking operation failed")
            self.reply(503, {"error": "The change could not be saved. Check the connection and try again."})


def main():
    parser = argparse.ArgumentParser(description="Run the local Frame cinema dashboard")
    parser.add_argument("--port", type=int, default=8000)
    args = parser.parse_args()
    load_env(PROJECT / ".env")
    try:
        store = Store()
        server = ThreadingHTTPServer(("127.0.0.1", args.port), Handler)
        server.store = store
    except Exception as exc:
        parser.exit(1, f"Cannot start Frame: {exc}\n")
    print(f"\n  FRAME · Cinema operations\n  http://127.0.0.1:{args.port}\n  Data: MySQL\n  Press Ctrl+C to stop.\n", flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\nFrame stopped.")
    finally:
        server.server_close()


if __name__ == "__main__":
    main()
