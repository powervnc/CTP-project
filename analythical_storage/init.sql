CREATE TABLE route (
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
    rid integer REFERENCES route,
    sid integer REFERENCES stop,
    PRIMARY KEY (rid, sid, date)
);

CREATE TABLE our_delay (
    date date,
    delay integer, 
    rid integer REFERENCES route,
    sid integer REFERENCES stop,
    PRIMARY KEY (rid, sid, date)
)
