FROM eclipse-temurin:21-jre AS jre
FROM python:3.11-slim

# Copy Java 21 directly (skips apt-get completely)
ENV JAVA_HOME=/opt/java/openjdk
ENV PATH="${JAVA_HOME}/bin:${PATH}"
COPY --from=jre /opt/java/openjdk $JAVA_HOME

# Install procps (required by Spark scripts like spark-submit / ps)
RUN echo 'Acquire::ForceIPv4 "true";' > /etc/apt/apt.conf.d/99force-ipv4 \
    && apt-get update \
    && apt-get install -y --no-install-recommends procps \
    && rm -rf /var/lib/apt/lists/*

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
