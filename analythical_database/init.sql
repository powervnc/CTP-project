CREATE TABLE line (
    id integer PRIMARY KEY,
    name text UNIQUE
);

CREATE TABLE stop (
    id integer PRIMARY KEY,
    name text UNIQUE
);

CREATE TABLE delay (
    date date,
    delay integer, 
    lid integer REFERENCES line,
    sid integer REFERENCES stop,
    PRIMARY KEY (lid, sid)
)


