
FROM python
ADD load_movie.py /
ADD booking_producer.py /
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
CMD ["python","./booking_producer.py"]
