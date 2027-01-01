-- Run with psql -XAtq -v ON_ERROR_STOP=1 against a quiescent source.
-- Emit sequence state only for durable extension tables whose owned
-- sequences are not themselves registered for pg_dump.
SELECT pg_catalog.format(
    'SELECT pg_catalog.format(''SELECT pg_catalog.setval(%%L::regclass, %%s, %%L);'', %L, last_value, is_called) FROM %s;',
    seq_name, seq_name)
FROM (
    SELECT DISTINCT pg_catalog.format('%I.%I', n.nspname, s.relname) AS seq_name
    FROM pg_catalog.pg_extension e
    JOIN pg_catalog.pg_depend d ON d.refobjid = ANY(e.extconfig)
    JOIN pg_catalog.pg_class s ON s.oid = d.objid AND s.relkind = 'S'
    JOIN pg_catalog.pg_namespace n ON n.oid = s.relnamespace
    WHERE e.extname = 'pg_tide'
      AND d.classid = 'pg_catalog.pg_class'::regclass
      AND d.refclassid = 'pg_catalog.pg_class'::regclass
      AND d.deptype IN ('a', 'i')
      AND d.refobjsubid > 0
      AND NOT (s.oid = ANY(e.extconfig))
) AS missing
ORDER BY seq_name
\gexec
