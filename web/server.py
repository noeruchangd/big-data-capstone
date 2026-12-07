"""Local cinema website and JSON API backed by MySQL."""
from __future__ import annotations

import argparse
import csv
import io
import json
import logging
import os
from pathlib import Path
from contextlib import contextmanager
from datetime import date, datetime, timedelta
from decimal import Decimal
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlsplit
from uuid import uuid4

ROOT = Path(__file__).resolve().parent
PROJECT = ROOT.parent


class ValidationError(Exception):
    pass


class ConflictError(ValidationError):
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


_REQUIRED_ENV_VARS = [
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


class Store:
    def __init__(self):
        self.query("SELECT movie_id FROM movies LIMIT 1")
        self.query("SELECT concession_amount, discount_amount FROM booking_analytics LIMIT 1")
        self.locations()
        self.showtimes()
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

    def query(self, sql, params=(), write=False, cursor=None):
        if cursor is not None:
            cursor.execute(sql, params)
            return cursor.rowcount if write else cursor.fetchall()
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

    @contextmanager
    def transaction(self):
        conn = self.connection()
        cursor = None
        try:
            conn.start_transaction(isolation_level="READ COMMITTED")
            cursor = conn.cursor(dictionary=True)
            yield cursor
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            if cursor is not None:
                cursor.close()
            conn.close()

    @staticmethod
    def revenue_category(amount):
        return "Low" if amount < 200000 else "Medium" if amount < 500000 else "High"

    def locations(self):
        return self.query("""SELECT c.city_name AS city, t.name AS theater
            FROM theaters t JOIN cities c ON c.city_id=t.city_id
            WHERE t.is_active=TRUE ORDER BY c.city_name, t.name""")

    def showtimes(self):
        return self.query("""SELECT st.showtime_id, st.movie_id, st.show_date,
            CAST(st.start_time AS CHAR) AS start_time, st.status,
            st.base_ticket_price, st.vip_surcharge, st.couple_surcharge,
            a.name AS auditorium, a.screen_format, c.city_name AS city, t.name AS theater
            FROM showtimes st JOIN movies m ON m.movie_id=st.movie_id
            JOIN auditoriums a ON a.auditorium_id=st.auditorium_id
            JOIN theaters t ON t.theater_id=a.theater_id JOIN cities c ON c.city_id=t.city_id
            WHERE m.status='NOW_SHOWING' AND t.is_active=TRUE
              AND st.status IN ('SELLING','SCHEDULED','SOLD_OUT')
            ORDER BY st.show_date, st.start_time, st.showtime_id""")

    @staticmethod
    def positive_id(value, label):
        if type(value) is not int or value <= 0:
            raise ValidationError(f"Choose a valid {label}.")
        return value

    def seating(self, showtime_id, cursor=None):
        self.positive_id(showtime_id, "showtime")
        rows = self.query("""SELECT st.*, CAST(st.start_time AS CHAR) AS start_time,
            CAST(st.end_time AS CHAR) AS end_time, m.title AS movie_name, m.status AS movie_status,
            a.name AS auditorium, a.screen_format, t.name AS theater, t.is_active AS theater_active,
            c.city_name AS city FROM showtimes st JOIN movies m ON m.movie_id=st.movie_id
            JOIN auditoriums a ON a.auditorium_id=st.auditorium_id
            JOIN theaters t ON t.theater_id=a.theater_id JOIN cities c ON c.city_id=t.city_id
            WHERE st.showtime_id=%s""", (showtime_id,), cursor=cursor)
        if not rows:
            raise ValidationError("Showtime not found.")
        showtime = rows[0]
        seats = self.query("""SELECT s.seat_id, s.row_label, s.seat_number, s.seat_type,
            CASE s.seat_type WHEN 'VIP' THEN %s+%s WHEN 'COUPLE' THEN %s+%s ELSE %s END AS price,
            CASE WHEN s.is_active=FALSE THEN 'UNAVAILABLE'
              WHEN EXISTS (SELECT 1 FROM booking_seats bs JOIN bookings b ON b.booking_id=bs.booking_id
                WHERE bs.showtime_id=%s AND bs.seat_id=s.seat_id
                AND b.booking_status IN ('CONFIRMED','PENDING_PAYMENT')) THEN 'BOOKED'
              WHEN EXISTS (SELECT 1 FROM seat_hold_items i JOIN seat_holds h ON h.hold_id=i.hold_id
                WHERE i.showtime_id=%s AND i.seat_id=s.seat_id AND h.status='ACTIVE'
                AND h.expires_at>CURRENT_TIMESTAMP) THEN 'HELD' ELSE 'AVAILABLE' END AS availability
            FROM seats s WHERE s.auditorium_id=%s ORDER BY s.row_label, s.seat_number""",
            (showtime["base_ticket_price"], showtime["vip_surcharge"], showtime["base_ticket_price"],
             showtime["couple_surcharge"], showtime["base_ticket_price"], showtime_id, showtime_id,
             showtime["auditorium_id"]), cursor=cursor)
        return dict(showtime=showtime, seats=seats)

    def attach_seating(self, rows, cursor=None):
        for row in rows:
            row["seats"] = []
        for offset in range(0, len(rows), 400):
            batch = rows[offset:offset+400]
            ids = [r["booking_id"] for r in batch]
            marks = ",".join("%s" for _ in ids)
            details = self.query(f"""SELECT b.booking_id, b.showtime_id, b.ticket_subtotal,
                u.full_name AS customer_name, st.show_date, CAST(st.start_time AS CHAR) AS start_time,
                a.name AS auditorium, a.screen_format FROM bookings b JOIN users u ON u.user_id=b.user_id
                JOIN showtimes st ON st.showtime_id=b.showtime_id
                JOIN auditoriums a ON a.auditorium_id=st.auditorium_id
                WHERE b.booking_id IN ({marks})""", ids, cursor=cursor)
            by_id = {r["booking_id"]: r for r in batch}
            for detail in details:
                by_id[detail["booking_id"]].update(detail)
            seats = self.query(f"""SELECT bs.booking_id, s.row_label, s.seat_number, s.seat_type,
                bs.seat_price AS price FROM booking_seats bs JOIN seats s ON s.seat_id=bs.seat_id
                WHERE bs.booking_id IN ({marks}) ORDER BY s.row_label, s.seat_number""", ids, cursor=cursor)
            for seat in seats:
                by_id[seat["booking_id"]]["seats"].append(seat)
        return rows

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
        self.attach_seating(rows)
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
                    locations=locations, showtimes=self.showtimes(),
                    customers=self.query("SELECT user_id, full_name, membership_tier FROM users ORDER BY full_name"),
                    movies=self.query("SELECT * FROM movies ORDER BY title"),
                    updated_at=datetime.now().isoformat(),
                    recent_limit=200)

    def create_booking(self, data):
        showtime_id = self.positive_id(data.get("showtime_id"), "showtime")
        user_id = self.positive_id(data.get("user_id"), "guest")
        seat_ids = data.get("seat_ids")
        if not isinstance(seat_ids, list) or not 1 <= len(seat_ids) <= 8:
            raise ValidationError("Select between 1 and 8 seats.")
        if any(type(i) is not int or i <= 0 for i in seat_ids) or len(set(seat_ids)) != len(seat_ids):
            raise ValidationError("Select distinct seats from the seating plan.")
        concessions, discount = data.get("concession_amount", 0), data.get("discount_amount", 0)
        if any(type(v) is not int or not 0 <= v <= 1000000000 for v in (concessions, discount)):
            raise ValidationError("Concessions and discount must be non-negative whole VND amounts up to 1,000,000,000.")
        booking_id = "WEB-" + uuid4().hex[:12].upper()
        try:
            with self.transaction() as cur:
                # Every website reservation/cancellation locks the showtime first.
                # Unique (showtime_id, seat_id) also protects against other writers.
                locked = self.query("SELECT showtime_id FROM showtimes WHERE showtime_id=%s FOR UPDATE",
                                    (showtime_id,), cursor=cur)
                if not locked:
                    raise ValidationError("Showtime not found.")
                self.query("SELECT seat_id FROM seats WHERE auditorium_id=(SELECT auditorium_id FROM showtimes WHERE showtime_id=%s) ORDER BY seat_id FOR UPDATE",
                           (showtime_id,), cursor=cur)
                plan = self.seating(showtime_id, cursor=cur)
                show = plan["showtime"]
                if show["status"] not in ("SELLING", "SCHEDULED") or show["movie_status"] != "NOW_SHOWING" or not show["theater_active"]:
                    raise ConflictError("This showtime is no longer accepting bookings.")
                if not self.query("SELECT user_id FROM users WHERE user_id=%s", (user_id,), cursor=cur):
                    raise ValidationError("Guest not found. Choose an existing guest.")
                available = {s["seat_id"]: s for s in plan["seats"]}
                if any(i not in available for i in seat_ids):
                    raise ValidationError("Selected seats do not belong to this auditorium.")
                if any(available[i]["availability"] != "AVAILABLE" for i in seat_ids):
                    raise ConflictError("One or more selected seats are no longer available. Refresh the seating plan and choose again.")
                selected = [available[i] for i in seat_ids]
                subtotal = sum(int(s["price"]) for s in selected)
                if discount > subtotal + concessions:
                    raise ValidationError("Discount cannot exceed the ticket and concession total.")
                total, now = subtotal + concessions - discount, datetime.now()
                # Expired/released holds and cancelled bookings must relinquish
                # their unique seat keys before the seats can be booked again.
                self.query("UPDATE seat_holds SET status='EXPIRED' WHERE showtime_id=%s AND status='ACTIVE' AND expires_at<=CURRENT_TIMESTAMP",
                           (showtime_id,), write=True, cursor=cur)
                self.query("DELETE FROM seat_hold_items WHERE showtime_id=%s AND hold_id IN (SELECT hold_id FROM seat_holds WHERE status<>'ACTIVE')",
                           (showtime_id,), write=True, cursor=cur)
                self.query("DELETE FROM booking_seats WHERE showtime_id=%s AND booking_id IN (SELECT booking_id FROM bookings WHERE booking_status IN ('CANCELLED','EXPIRED'))",
                           (showtime_id,), write=True, cursor=cur)
                self.query("""INSERT INTO bookings (booking_id, user_id, showtime_id, ticket_subtotal,
                    concession_subtotal, discount_amount, total_amount, booking_status, booked_at, confirmed_at)
                    VALUES (%s,%s,%s,%s,%s,%s,%s,'CONFIRMED',%s,%s)""",
                    (booking_id, user_id, showtime_id, subtotal, concessions, discount, total, now, now), write=True, cursor=cur)
                for seat in selected:
                    self.query("INSERT INTO booking_seats (booking_id, showtime_id, seat_id, seat_price) VALUES (%s,%s,%s,%s)",
                               (booking_id, showtime_id, seat["seat_id"], seat["price"]), write=True, cursor=cur)
                # Analytics has one unit-price column; individual seat prices and
                # the exact ticket subtotal remain in the transactional tables.
                self.query("""INSERT INTO booking_analytics (booking_id, movie_id, movie_name, city, theater,
                    tickets, ticket_price, concession_amount, discount_amount, total_amount,
                    booking_status, booking_time, booking_date, booking_hour, revenue_category)
                    VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,'CONFIRMED',%s,%s,%s,%s)""",
                    (booking_id, show["movie_id"], show["movie_name"], show["city"], show["theater"],
                     len(selected), round(subtotal / len(selected)), concessions, discount, total,
                     now, now.date(), now.hour, self.revenue_category(total)), write=True, cursor=cur)
        except Exception as exc:
            if getattr(exc, "errno", None) in (1062, 1205, 1213):
                raise ConflictError("The seats changed while confirming. Refresh the seating plan and try again.") from exc
            raise
        return self.get_booking(booking_id)

    def get_booking(self, booking_id):
        rows = self.query("""SELECT b.*, a.checked_in_at FROM booking_analytics b
            LEFT JOIN attendance a ON a.booking_id=b.booking_id WHERE b.booking_id = %s""", (booking_id,))
        if not rows:
            raise ValidationError("Booking not found. Check the booking ID.")
        return self.attach_seating(rows)[0]

    def mutate_booking(self, booking_id, action):
        if action not in ("check-in", "cancel"):
            raise ValidationError("Unknown booking action.")
        details = self.get_booking(booking_id)
        with self.transaction() as cur:
            if details.get("showtime_id"):
                self.query("SELECT showtime_id FROM showtimes WHERE showtime_id=%s FOR UPDATE",
                           (details["showtime_id"],), cursor=cur)
            rows = self.query("SELECT booking_status FROM booking_analytics WHERE booking_id=%s FOR UPDATE",
                              (booking_id,), cursor=cur)
            attendance = self.query("SELECT checked_in_at FROM attendance WHERE booking_id=%s FOR UPDATE",
                                    (booking_id,), cursor=cur)
            operational = self.query("SELECT booking_status FROM bookings WHERE booking_id=%s FOR UPDATE",
                                     (booking_id,), cursor=cur)
            if action == "check-in":
                if rows[0]["booking_status"] != "CONFIRMED" or (operational and operational[0]["booking_status"] != "CONFIRMED"):
                    raise ValidationError("Only confirmed bookings can be checked in.")
                self.query("INSERT IGNORE INTO attendance (booking_id, checked_in_at) VALUES (%s,%s)",
                           (booking_id, datetime.now()), write=True, cursor=cur)
            else:
                if attendance:
                    raise ValidationError("A checked-in booking cannot be cancelled.")
                self.query("UPDATE bookings SET booking_status='CANCELLED' WHERE booking_id=%s",
                           (booking_id,), write=True, cursor=cur)
                self.query("DELETE FROM booking_seats WHERE booking_id=%s", (booking_id,), write=True, cursor=cur)
                self.query("UPDATE booking_analytics SET booking_status='CANCELLED' WHERE booking_id=%s",
                           (booking_id,), write=True, cursor=cur)
        return self.get_booking(booking_id)

    def export(self, params):
        where, values = self.filters(params)
        rows = self.query(f"""SELECT b.*, a.checked_in_at FROM booking_analytics b
            LEFT JOIN attendance a ON a.booking_id=b.booking_id WHERE {where}
            ORDER BY b.booking_time DESC""", values)
        self.attach_seating(rows)
        output = io.StringIO(newline="")
        fields = ["booking_id", "movie_name", "city", "theater", "showtime_id", "show_date", "start_time", "auditorium", "seat_labels", "tickets", "ticket_price_vnd", "ticket_subtotal_vnd", "concession_amount_vnd", "discount_amount_vnd", "total_amount_vnd", "booking_status", "booking_time", "checked_in_at"]
        writer = csv.DictWriter(output, fieldnames=fields)
        writer.writeheader()
        for row in rows:
            row["seat_labels"] = ", ".join(f"{s['row_label']}{s['seat_number']}" for s in row["seats"])
            row["ticket_subtotal_vnd"] = row.get("ticket_subtotal", row["tickets"] * row["ticket_price"])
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
            parts = path.path.strip("/").split("/")
            if len(parts) == 4 and parts[:2] == ["api", "showtimes"] and parts[3] == "seats":
                try:
                    showtime_id = int(parts[2])
                except ValueError:
                    raise ValidationError("Choose a valid showtime.")
                return self.reply(200, self.server.store.seating(showtime_id))
            if path.path.startswith("/api/bookings/"):
                return self.reply(200, self.server.store.get_booking(path.path.split("/")[-1]))
            assets = {"/": ("index.html", "text/html"), "/app.js": ("app.js", "text/javascript"),
                      "/style.css": ("style.css", "text/css"), "/art.svg": ("art.svg", "image/svg+xml"),
                      "/favicon.svg": ("favicon.svg", "image/svg+xml")}
            if path.path not in assets:
                return self.reply(404, {"error": "Not found"})
            filename, content_type = assets[path.path]
            self.reply(200, (ROOT / "static" / filename).read_bytes(), content_type + "; charset=utf-8")
        except ConflictError as exc:
            self.reply(409, {"error": str(exc)})
        except ValidationError as exc:
            self.reply(400, {"error": str(exc)})
        except Exception:
            logging.exception("Request failed")
            self.reply(503, {"error": "The data source is unavailable. Check the server terminal and try again."})

    def do_POST(self):
        # The app uses JSON and no CORS. Reject foreign origins and DNS-rebinding hosts.
        host = self.headers.get("Host", "")
        origin = self.headers.get("Origin")
        bind_addr = self.server.server_address[0]
        in_cluster = bind_addr == "0.0.0.0"
        if not in_cluster and (host.split(":")[0] not in ("localhost", "127.0.0.1", "[::1]") or (origin and origin != f"http://{host}")):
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
        except ConflictError as exc:
            self.reply(409, {"error": str(exc)})
        except (ValidationError, ValueError, TypeError) as exc:
            self.reply(400, {"error": str(exc)})
        except Exception:
            logging.exception("Booking operation failed")
            self.reply(503, {"error": "The change could not be saved. Check the connection and try again."})


def main():
    parser = argparse.ArgumentParser(description="Run the local Frame cinema dashboard")
    parser.add_argument("--port", type=int, default=8000)
    parser.add_argument("--bind", default="127.0.0.1", help="Bind address (use 0.0.0.0 in containers)")
    args = parser.parse_args()
    load_env(PROJECT / ".env")
    try:
        store = Store()
        server = ThreadingHTTPServer((args.bind, args.port), Handler)
        server.store = store
    except Exception as exc:
        parser.exit(1, f"Cannot start Frame: {exc}\n")
    print(f"\n  FRAME · Cinema operations\n  http://{args.bind}:{args.port}\n  Data: MySQL\n  Press Ctrl+C to stop.\n", flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\nFrame stopped.")
    finally:
        server.server_close()


if __name__ == "__main__":
    main()
