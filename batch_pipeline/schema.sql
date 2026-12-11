-- This file should contain all code required to create & seed database tables.

-- schema.sql: creates and seeds the LMNH "museum" database.
-- Safe to run repeatedly:  psql museum -f schema.sql

-- 1. Remove old tables so the script can be re-run from scratch
DROP TABLE IF EXISTS request_interaction CASCADE;
DROP TABLE IF EXISTS rating_interaction CASCADE;
DROP TABLE IF EXISTS request CASCADE;
DROP TABLE IF EXISTS rating CASCADE;
DROP TABLE IF EXISTS exhibition CASCADE;
DROP TABLE IF EXISTS floor CASCADE;
DROP TABLE IF EXISTS department CASCADE;

-- 2. Master data tables (small, rarely change)
CREATE TABLE department (
    department_id SMALLINT GENERATED ALWAYS AS IDENTITY,
    department_name VARCHAR(100) UNIQUE NOT NULL,
    PRIMARY KEY (department_id)
);

CREATE TABLE floor (
    floor_id SMALLINT GENERATED ALWAYS AS IDENTITY,
    floor_name VARCHAR(100) UNIQUE NOT NULL,
    PRIMARY KEY (floor_id)
);

CREATE TABLE exhibition (
    exhibition_id SMALLINT GENERATED ALWAYS AS IDENTITY,
    exhibition_name VARCHAR(100) NOT NULL,
    exhibition_description TEXT,
    department_id SMALLINT NOT NULL,
    floor_id SMALLINT NOT NULL,
    exhibition_start_date DATE NOT NULL,
    public_id TEXT UNIQUE NOT NULL,
    PRIMARY KEY (exhibition_id),
    FOREIGN KEY (department_id) REFERENCES department(department_id),
    FOREIGN KEY (floor_id) REFERENCES floor(floor_id)
);

CREATE TABLE rating (
    rating_id SMALLINT GENERATED ALWAYS AS IDENTITY,
    rating_value SMALLINT UNIQUE NOT NULL CHECK (rating_value BETWEEN 0 AND 4),
    rating_description VARCHAR(100) NOT NULL,
    PRIMARY KEY (rating_id)
);

CREATE TABLE request (
    request_id SMALLINT GENERATED ALWAYS AS IDENTITY,
    request_value SMALLINT UNIQUE NOT NULL CHECK (request_value BETWEEN 0 AND 1),
    request_description VARCHAR(100) NOT NULL,
    PRIMARY KEY (request_id)
);

-- 3. Transactional data tables (one row per button press, will grow large)
CREATE TABLE rating_interaction (
    rating_interaction_id BIGINT GENERATED ALWAYS AS IDENTITY,
    exhibition_id SMALLINT NOT NULL,
    rating_id SMALLINT NOT NULL,
    event_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (rating_interaction_id),
    FOREIGN KEY (exhibition_id) REFERENCES exhibition(exhibition_id),
    FOREIGN KEY (rating_id) REFERENCES rating(rating_id)
);

CREATE TABLE request_interaction (
    request_interaction_id BIGINT GENERATED ALWAYS AS IDENTITY,
    exhibition_id SMALLINT NOT NULL,
    request_id SMALLINT NOT NULL,
    event_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (request_interaction_id),
    FOREIGN KEY (exhibition_id) REFERENCES exhibition(exhibition_id),
    FOREIGN KEY (request_id) REFERENCES request(request_id)
);

-- 4. Indexes for the queries expected (per exhibition, over time)
CREATE INDEX idx_rating_interaction_exhibition ON rating_interaction (exhibition_id);
CREATE INDEX idx_rating_interaction_event_at ON rating_interaction (event_at);
CREATE INDEX idx_request_interaction_exhibition ON request_interaction (exhibition_id);
CREATE INDEX idx_request_interaction_event_at ON request_interaction (event_at);

-- 5. Seed the master data
-- From the exhibition JSON files
INSERT INTO department (department_name) VALUES
    ('Entomology'),
    ('Geology'),
    ('Paleontology'),
    ('Zoology'),
    ('Ecology');

INSERT INTO floor (floor_name) VALUES
    ('Vault'),
    ('1'),
    ('2'),
    ('3');

-- From the project brief (the kiosks only send the numbers)
INSERT INTO rating (rating_value, rating_description) VALUES
    (0, 'Terrible'),
    (1, 'Bad'),
    (2, 'Neutral'),
    (3, 'Good'),
    (4, 'Amazing');

INSERT INTO request (request_value, request_description) VALUES
    (0, 'Assistance'),
    (1, 'Emergency');

-- From the exhibition JSON files (department and floor looked up by name)
INSERT INTO exhibition
    (exhibition_name, exhibition_description, department_id, floor_id, exhibition_start_date, public_id)
VALUES
    ('Measureless to Man',
     'An immersive 3D experience: delve deep into a previously-inaccessible cave system.',
     (SELECT department_id FROM department WHERE department_name = 'Geology'),
     (SELECT floor_id FROM floor WHERE floor_name = '1'),
     '2021-08-23', 'EXH_00'),
    ('Adaptation',
     'How insect evolution has kept pace with an industrialised world',
     (SELECT department_id FROM department WHERE department_name = 'Entomology'),
     (SELECT floor_id FROM floor WHERE floor_name = 'Vault'),
     '2019-07-01', 'EXH_01'),
    ('The Crenshaw Collection',
     'An exhibition of 18th Century watercolours, mostly focused on South American wildlife',
     (SELECT department_id FROM department WHERE department_name = 'Zoology'),
     (SELECT floor_id FROM floor WHERE floor_name = '2'),
     '2021-03-03', 'EXH_02'),
    ('Cetacean Sensations',
     'Whales: from ancient myth to critically endangered.',
     (SELECT department_id FROM department WHERE department_name = 'Zoology'),
     (SELECT floor_id FROM floor WHERE floor_name = '1'),
     '2019-07-01', 'EXH_03'),
    ('Our Polluted World',
     'A hard-hitting exploration of humanity''s impact on the environment.',
     (SELECT department_id FROM department WHERE department_name = 'Ecology'),
     (SELECT floor_id FROM floor WHERE floor_name = '3'),
     '2021-05-12', 'EXH_04'),
    ('Thunder Lizards',
     'How new research is making scientists rethink what dinosaurs really looked like.',
     (SELECT department_id FROM department WHERE department_name = 'Paleontology'),
     (SELECT floor_id FROM floor WHERE floor_name = '1'),
     '2023-02-01', 'EXH_05');