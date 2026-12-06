import os
import mysql.connector
from mysql.connector import pooling
from dotenv import load_dotenv

load_dotenv()


class MySQLDatabase:
    def __init__(self, pool_size=5):
        self.pool = pooling.MySQLConnectionPool(
            pool_size=pool_size,
            host=os.getenv("MYSQL_HOST"),
            port=int(os.getenv("MYSQL_PORT", "3306")),
            database=os.getenv("MYSQL_DATABASE"),
            user=os.getenv("MYSQL_USER"),
            password=os.getenv("MYSQL_PASSWORD"),
            connection_timeout=5,
            charset="utf8mb4",
            collation="utf8mb4_unicode_ci",
        )

    def query(self, sql, params=(), write=False):
        conn = self.pool.get_connection()
        cursor = None
        try:
            cursor = conn.cursor(dictionary=True)
            cursor.execute(sql, params)
            if write:
                conn.commit()
                return cursor.lastrowid
            return cursor.fetchall()
        except Exception:
            if write:
                conn.rollback()
            raise
        finally:
            if cursor:
                cursor.close()
            conn.close()

    # A dedicated search-lock-write seat 
    def hold_seat(self, hold_id: int, showtime_id: int, seat_id: int) -> tuple[bool, str]:
        conn = self.pool.get_connection()
        cursor = None
        try:
            cursor = conn.cursor(dictionary=True)

            # Blocker
            cursor.execute(
                """
                SELECT showtime_id, seat_id
                FROM showtime_seats
                WHERE showtime_id = %s AND seat_id = %s
                FOR UPDATE
                """,
                (showtime_id, seat_id),
            )
            locked_row = cursor.fetchone()
            if not locked_row:
                conn.rollback()
                return False

            cursor.execute(
                """
                SELECT 1
                FROM seat_hold_items shi
                JOIN seat_holds sh ON sh.hold_id = shi.hold_id
                WHERE sh.showtime_id = %s
                AND shi.seat_id = %s
                AND sh.status = 'ACTIVE'
                AND sh.expires_at > NOW(6)
                LIMIT 1
                """,
                (showtime_id, seat_id),
            )
            existing_hold = cursor.fetchone()
            if existing_hold:
                conn.rollback()
                return False

            cursor.execute(
                """
                INSERT INTO seat_hold_items (hold_id, showtime_id, seat_id)
                VALUES (%s, %s, %s)
                """,
                (hold_id, showtime_id, seat_id),
            )

            conn.commit()
            return True

        except mysql.connector.Error as err:
            conn.rollback()
            if err.errno == 1062:
                return False
        finally:
            if cursor:
                cursor.close()
            conn.close()
