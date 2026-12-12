-- M-PG-REF-16: a `reg*` column. Binary COPY carries the raw OID, and the
-- restored `ref_base` has another one, so the value would name a different
-- relation (or none) on the destination.
CREATE TABLE ref_base (id integer, payload text);
INSERT INTO ref_base SELECT g, 'r-' || g FROM generate_series(1, 3) g;
CREATE TABLE ref_reg (id integer, target regclass);
INSERT INTO ref_reg VALUES (1, 'ref_base'), (2, 'pg_class');
