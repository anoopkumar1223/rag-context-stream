CREATE TABLE documents (
   id          BIGSERIAL PRIMARY KEY,
   title       TEXT        NOT NULL,
   content     TEXT        NOT NULL,
   source      TEXT,
   created_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
   updated_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);


-- Emit the full old row on UPDATE/DELETE (otherwise only the primary key is sent).
ALTER TABLE documents REPLICA IDENTITY FULL;


CREATE OR REPLACE FUNCTION set_updated_at() RETURNS trigger AS $$
BEGIN
   NEW.updated_at = now();
   RETURN NEW;
END;
$$ LANGUAGE plpgsql;


CREATE TRIGGER documents_set_updated_at
   BEFORE UPDATE ON documents
   FOR EACH ROW EXECUTE FUNCTION set_updated_at();
