FROM python:3.11-slim

WORKDIR /app

# Install dependencies
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Copy pipeline source files
COPY booking_producer.py .
COPY booking_stream.py .
COPY booking_storing.py .
COPY booking_dashboard.py .
COPY booking_dashboard_p1.py .
COPY booking_dashboard_p2.py .
COPY booking_dashboard_p3.py .
COPY load_movie.py .
COPY validate_movies.py .

# Copy data directory (init.py, schema.sql, seed.sql, sql_cursor.py)
COPY data/ ./data/

CMD ["python", "booking_producer.py"]
