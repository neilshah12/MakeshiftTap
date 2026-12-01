-- One row per tracked account: where it lives and how far we've synced.
CREATE TABLE repo_state (
  did         text PRIMARY KEY,
  handle      text,
  pds         text NOT NULL,
  state       text NOT NULL,          -- new / backfilling / synced
  rev         text,
  updated_at  timestamptz NOT NULL DEFAULT now()
);

-- One row per record (post, like, follow, ...) across all tracked accounts.
CREATE TABLE records (
  did         text NOT NULL,
  collection  text NOT NULL,          -- e.g. app.bsky.feed.post
  rkey        text NOT NULL,          -- the part after the slash in the path
  cid         text NOT NULL,
  record      jsonb NOT NULL,
  rev         text NOT NULL,
  indexed_at  timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (did, collection, rkey)
);