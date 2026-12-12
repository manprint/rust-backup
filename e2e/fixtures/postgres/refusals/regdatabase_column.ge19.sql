-- M-PG-REF-17: `regdatabase`, the `reg*` type PostgreSQL 19 adds. It is stored
-- as the database's OID, and the database this very plan re-creates gets a new
-- one on the destination.
CREATE TABLE ref_base (id integer, payload text);
INSERT INTO ref_base SELECT g, 'r-' || g FROM generate_series(1, 3) g;
CREATE TABLE ref_regdatabase (id integer, db regdatabase, dbs regdatabase[]);
INSERT INTO ref_regdatabase VALUES
  (1, current_database()::regdatabase, NULL),
  (2, 'template1', ARRAY['postgres', 'template0']::regdatabase[]);
