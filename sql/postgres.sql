-- The statements of the Postgres store, shared by every host, each under its name.
-- $1 is the namespace and $2 the key. Instants are milliseconds since the epoch.

-- § fzg7hw4g5.a@0qtsr
-- name: schema
CREATE SCHEMA IF NOT EXISTS substantial;
CREATE TABLE substantial.version (version integer NOT NULL);
INSERT INTO substantial.version VALUES (1);
CREATE TABLE substantial.objects (
  ns text COLLATE "C" NOT NULL,
  key text COLLATE "C" NOT NULL,
  etag text NOT NULL,
  expires_at bigint,
  PRIMARY KEY (ns, key)
);
CREATE INDEX objects_expires_at ON substantial.objects (ns, expires_at) WHERE expires_at IS NOT NULL;
CREATE TABLE substantial.parts (
  ns text COLLATE "C" NOT NULL,
  key text COLLATE "C" NOT NULL,
  n integer NOT NULL,
  data bytea NOT NULL,
  PRIMARY KEY (ns, key, n),
  FOREIGN KEY (ns, key) REFERENCES substantial.objects ON DELETE CASCADE
);

-- § end fzg7hw4g5.a

-- Asked of the catalog: a session keeps the answer of `to_regclass` that a table is missing, even
-- once it waited for the process that created it.
-- name: exists
SELECT EXISTS (
  SELECT FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
  WHERE n.nspname = 'substantial' AND c.relname = 'version'
);

-- Held to the end of a transaction by the process that creates the tables.
-- name: lock
SELECT pg_advisory_xact_lock(hashtext('substantial'));

-- name: version
SELECT version FROM substantial.version;

-- name: session
SELECT set_config('synchronous_commit', 'on', false),
  set_config('default_transaction_isolation', 'read committed', false),
  set_config('client_min_messages', 'warning', false),
  current_setting('fsync') = 'on' AS fsync,
  current_setting('server_encoding') = 'UTF8' AS utf8,
  pg_is_in_recovery() AS standby,
  current_setting('synchronous_standby_names') <> '' AS synchronous;

-- $3 the new ETag, $4 the days it is kept or null, $5 the parts.
-- § fzg7hw4g5.b@9yc27
-- A create that waited for a delete or another create holds a snapshot older than the parts it
-- finds, so it writes over them instead of comparing with what it saw.
-- name: create
WITH new AS (
  SELECT (ord - 1)::integer AS n, data FROM unnest($5::bytea[]) WITH ORDINALITY AS t (data, ord)
), won AS (
  INSERT INTO substantial.objects AS o (ns, key, etag, expires_at)
  VALUES ($1, $2, $3, (extract(epoch FROM clock_timestamp()) * 1000)::bigint + $4::bigint * 86400000)
  ON CONFLICT (ns, key) DO UPDATE SET etag = excluded.etag, expires_at = excluded.expires_at
    WHERE o.expires_at <= (extract(epoch FROM now()) * 1000)::bigint
  RETURNING 1
), stored AS (
  INSERT INTO substantial.parts (ns, key, n, data) SELECT $1, $2, new.n, new.data FROM new, won
  ON CONFLICT (ns, key, n) DO UPDATE SET data = excluded.data
), cut AS (
  DELETE FROM substantial.parts p USING won
  WHERE p.ns = $1 AND p.key = $2 AND p.n >= cardinality($5::bytea[])
)
SELECT EXISTS (SELECT FROM won);

-- $3 the new ETag, $4 the days it is kept or null, $5 the numbers of the parts sent, $6 their bytes,
-- $7 how many the value has, $8 the ETag named, whose value holds the parts left out.
-- The ETag named still current means no write since this statement's snapshot, so the parts it
-- sees are those the key holds. `ON CONFLICT` would lock, and log, the parts that did not change.
-- name: cas
WITH new AS (
  SELECT n, data FROM unnest($5::integer[], $6::bytea[]) AS t (n, data)
), won AS (
  UPDATE substantial.objects SET etag = $3,
    expires_at = (extract(epoch FROM clock_timestamp()) * 1000)::bigint + $4::bigint * 86400000
  WHERE ns = $1 AND key = $2 AND etag = $8
    AND (expires_at IS NULL OR expires_at > (extract(epoch FROM now()) * 1000)::bigint)
  RETURNING 1
), changed AS (
  UPDATE substantial.parts p SET data = new.data FROM new, won
  WHERE p.ns = $1 AND p.key = $2 AND p.n = new.n AND p.data <> new.data
), added AS (
  INSERT INTO substantial.parts (ns, key, n, data) SELECT $1, $2, new.n, new.data FROM new, won
  WHERE NOT EXISTS (
    SELECT FROM substantial.parts p WHERE p.ns = $1 AND p.key = $2 AND p.n = new.n
  )
), cut AS (
  DELETE FROM substantial.parts p USING won
  WHERE p.ns = $1 AND p.key = $2 AND p.n >= $7::integer
)
SELECT EXISTS (SELECT FROM won);

-- § end fzg7hw4g5.b

-- § xkscr444q.a@r6zcr
-- name: get
SELECT o.etag, string_agg(p.data, ''::bytea ORDER BY p.n) AS data
FROM substantial.objects o JOIN substantial.parts p USING (ns, key)
WHERE o.ns = $1 AND o.key = $2
  AND (o.expires_at IS NULL OR o.expires_at > (extract(epoch FROM now()) * 1000)::bigint)
GROUP BY o.etag;

-- § end xkscr444q.a

-- $2 the prefix, $3 the key to start after, $4 the bound above the prefix, $5 the most keys.
-- name: list
SELECT key, etag, expires_at IS NOT NULL FROM substantial.objects
WHERE ns = $1 AND key >= $2 AND key > $3 AND key < $4
  AND (expires_at IS NULL OR expires_at > (extract(epoch FROM now()) * 1000)::bigint)
ORDER BY key LIMIT $5;

-- name: delete
WITH gone AS (DELETE FROM substantial.objects WHERE ns = $1 AND key = $2 RETURNING 1)
SELECT EXISTS (SELECT FROM gone);

-- One expired key, one no other transaction holds.
-- name: sweep
WITH gone AS (
  DELETE FROM substantial.objects o USING (
    SELECT ns, key FROM substantial.objects
    WHERE ns = $1 AND expires_at <= (extract(epoch FROM now()) * 1000)::bigint
    LIMIT 1 FOR UPDATE SKIP LOCKED
  ) expired
  WHERE o.ns = expired.ns AND o.key = expired.key
  RETURNING 1
)
SELECT EXISTS (SELECT FROM gone);

-- A transaction that writes to the log and changes nothing: once the standby has it, it has every
-- commit before it.
-- name: fence
SELECT pg_logical_emit_message(true, 'substantial', '');

-- name: synchronous
SELECT current_setting('synchronous_standby_names') <> '';

-- $1 the channel, $2 the payloads. Nothing is lost with this commit, so it does not wait for the
-- disk, which it would do holding a lock of the whole server.
-- name: notify
SELECT set_config('synchronous_commit', 'off', true), pg_notify($1, payload)
FROM unnest($2::text[]) AS payload;
