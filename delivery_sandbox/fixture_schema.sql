-- A small schema in the platform database of the sandbox, enough to check that a delivered stack
-- reaches the database as its owner role. It holds no data of any real source.
CREATE SCHEMA sandbox;

CREATE TABLE sandbox.matches (
    match_id bigint PRIMARY KEY,
    played_on date NOT NULL,
    winner text NOT NULL CHECK (winner IN ('team_a', 'team_b'))
);

INSERT INTO sandbox.matches (match_id, played_on, winner)
VALUES (1, DATE '2026-01-01', 'team_a'), (2, DATE '2026-01-02', 'team_b');
