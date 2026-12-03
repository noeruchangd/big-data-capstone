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