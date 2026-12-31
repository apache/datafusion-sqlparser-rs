INSERT INTO t (a) VALUES ('x') ON CONFLICT (lower(a)) WHERE a IS NOT NULL DO NOTHING;
INSERT INTO t (a, b) VALUES ('x', 1) ON CONFLICT (pg_catalog.lower(a) COLLATE "C" pg_catalog.text_pattern_ops, (b + 1)) DO NOTHING;
INSERT INTO t (a) VALUES ('x') ON CONFLICT (exists) DO NOTHING;
