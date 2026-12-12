-- M-PG-TAB-19: `oid8`, the 64-bit object identifier PostgreSQL 19 adds. It is a
-- plain number, not a reference the destination has to resolve, so it has to
-- come back bit for bit; the values straddle the 32-bit limit of `oid`. Loaded
-- before 10_tables.sql, so it depends only on 00_roles.sql.
CREATE TABLE mx.t_tab_19 (
  id     integer PRIMARY KEY,
  big    oid8 NOT NULL,
  bigs   oid8[]
);
INSERT INTO mx.t_tab_19 (id, big, bigs) VALUES
  (1, '0', '{}'),
  (2, '4294967295', '{1,4294967296}'),
  (3, '4294967296', NULL),
  (4, '18446744073709551615', '{18446744073709551615,0}');
