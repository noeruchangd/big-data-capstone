@REM  You have to activated hadoop manually
@REM  And you must have installed mysql on your machine, too

@echo off
setlocal

python data/init.py
if errorlevel 1 exit /b %errorlevel%

docker compose up -d
if errorlevel 1 exit /b %errorlevel%

docker exec -i movie-kafka /opt/kafka/bin/kafka-topics.sh --create --topic booking_events --bootstrap-server 127.0.0.1:9092 --partitions 3 --replication-factor 1 --if-not-exists
if errorlevel 1 exit /b %errorlevel%

python load_movie.py
if errorlevel 1 exit /b %errorlevel%

python validate_movies.py
if errorlevel 1 exit /b %errorlevel%

python booking_producer.py
if errorlevel 1 exit /b %errorlevel%

echo ============================
echo.
echo Initialization finished
endlocal