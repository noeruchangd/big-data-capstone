USE movie_ticket_db;

INSERT INTO movies (
    movie_id,
    title
)
VALUES
    ('1311031', 'Spider-Man: Brand New Day'),
    ('1061474', 'The Odyssey'),
    ('1299651', 'Hoppers'),
    ('1242898', 'Predator: Badlands'),
    ('1234821', 'Jurassic World Rebirth')
ON DUPLICATE KEY UPDATE
    title = VALUES(title);

INSERT INTO concessions (
    concession_item_id,
    concession_item,
    unit_price
)
VALUES
    ('C011001', 'Small Popcorn', 35000),
    ('C011002', 'Medium Popcorn', 50000),
    ('C011003', 'Large Popcorn', 75000),
    ('C012003', 'Large Caramel Popcorn', 85000),
    ('C013003', 'Large Cheese Popcorn', 85000),
    ('C014003', 'Large Strawberry Popcorn', 85000),
    ('C015003', 'Large Rainbow Popcorn', 85000),
    ('C021001', 'Small Cola', 20000),
    ('C021002', 'Medium Cola', 30000),
    ('C021003', 'Jumbo Cola', 40000),
    ('C022001', 'Small Tea', 20000),
    ('C022002', 'Medium Tea', 30000),
    ('C022003', 'Jumbo Tea', 40000),
    ('C023001', 'Small Juice', 30000),
    ('C023002', 'Medium Juice', 40000),
    ('C023003', 'Jumbo Juice', 50000),
    ('C031001', 'Chocolate Bar', 30000),
    ('C032001', 'Candy Bar', 30000),
    ('C033001', 'Granola Bar', 20000)
ON DUPLICATE KEY UPDATE
    concession_item = VALUES(concession_item);

