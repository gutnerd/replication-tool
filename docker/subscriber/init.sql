-- Subscriber tables must exist before CREATE SUBSCRIPTION ... WITH (copy_data = true)
CREATE TABLE demo_a (
    id   INTEGER PRIMARY KEY,
    name TEXT NOT NULL
);

CREATE TABLE demo_b (
    id   INTEGER PRIMARY KEY,
    name TEXT NOT NULL
);
