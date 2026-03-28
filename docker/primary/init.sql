-- Logical replication publisher (runs once on first primary volume init)
-- Two streams: publication name matches subscription name (sub_a / sub_b).

CREATE TABLE demo_a (
    id   INTEGER PRIMARY KEY,
    name TEXT NOT NULL
);

INSERT INTO demo_a (id, name) VALUES (1, 'alpha'), (2, 'bravo');

CREATE TABLE demo_b (
    id   INTEGER PRIMARY KEY,
    name TEXT NOT NULL
);

INSERT INTO demo_b (id, name) VALUES (10, 'ten'), (20, 'twenty');

CREATE PUBLICATION sub_a FOR TABLE demo_a;
CREATE PUBLICATION sub_b FOR TABLE demo_b;
