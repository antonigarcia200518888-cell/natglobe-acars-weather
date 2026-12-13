-- Additive, rerunnable. No data copied from the shared aircraft/crew records.
CREATE TABLE IF NOT EXISTS pl_pilot (
 owner_key text PRIMARY KEY, name text NOT NULL, revision integer NOT NULL DEFAULT 0,
 settings jsonb NOT NULL DEFAULT '{}', baseline jsonb
);
CREATE TABLE IF NOT EXISTS pl_batch (
 owner_key text REFERENCES pl_pilot, id uuid, created timestamptz NOT NULL DEFAULT now(),
 label text NOT NULL, rolled_back timestamptz, PRIMARY KEY(owner_key,id)
);
CREATE TABLE IF NOT EXISTS pl_document (
 owner_key text REFERENCES pl_pilot, id uuid, name text NOT NULL, mime text NOT NULL,
 content bytea NOT NULL CHECK(octet_length(content) BETWEEN 1 AND 2097152),
 digest text NOT NULL, metadata jsonb NOT NULL, previous uuid,
 created timestamptz NOT NULL DEFAULT now(), PRIMARY KEY(owner_key,id),
 UNIQUE(owner_key,digest), FOREIGN KEY(owner_key,previous) REFERENCES pl_document(owner_key,id)
);
CREATE TABLE IF NOT EXISTS pl_qualification (
 owner_key text REFERENCES pl_pilot, id uuid, kind text NOT NULL, issued date, expiry date,
 document_id uuid, payload jsonb NOT NULL, batch uuid, archived boolean NOT NULL DEFAULT false,
 PRIMARY KEY(owner_key,id), FOREIGN KEY(owner_key,document_id) REFERENCES pl_document(owner_key,id),
 FOREIGN KEY(owner_key,batch) REFERENCES pl_batch(owner_key,id)
);
CREATE TABLE IF NOT EXISTS pl_flight (
 owner_key text REFERENCES pl_pilot, id uuid, number integer CHECK(number>0),
 registration text NOT NULL, flown date NOT NULL, started timestamptz, ended timestamptz,
 total_minutes integer CHECK(total_minutes BETWEEN 0 AND 4320), flight_ref text, document_id uuid,
 status text NOT NULL CHECK(status IN ('Draft','Confirmed','Void')), payload jsonb NOT NULL, batch uuid,
 PRIMARY KEY(owner_key,id), FOREIGN KEY(owner_key,document_id) REFERENCES pl_document(owner_key,id),
 FOREIGN KEY(owner_key,batch) REFERENCES pl_batch(owner_key,id)
);
CREATE UNIQUE INDEX IF NOT EXISTS pl_paper ON pl_flight(owner_key,number) WHERE status<>'Void';
CREATE UNIQUE INDEX IF NOT EXISTS pl_source ON pl_flight(owner_key,flight_ref) WHERE status<>'Void';
CREATE INDEX IF NOT EXISTS pl_dates ON pl_flight(owner_key,flown);
CREATE TABLE IF NOT EXISTS pl_leg (
 owner_key text, flight uuid, seq integer, departure text NOT NULL, arrival text NOT NULL,
 PRIMARY KEY(owner_key,flight,seq), FOREIGN KEY(owner_key,flight) REFERENCES pl_flight(owner_key,id)
);
-- Counts are not individual clock events. Never invent individual timestamps.
CREATE TABLE IF NOT EXISTS pl_measure (
 owner_key text, flight uuid, kind text, amount integer NOT NULL CHECK(amount>=0),
 PRIMARY KEY(owner_key,flight,kind), FOREIGN KEY(owner_key,flight) REFERENCES pl_flight(owner_key,id)
);
CREATE TABLE IF NOT EXISTS pl_revision (
 owner_key text REFERENCES pl_pilot, seq bigint GENERATED ALWAYS AS IDENTITY, entity uuid,
 actor text NOT NULL, action text NOT NULL, recorded timestamptz NOT NULL DEFAULT now(),
 snapshot jsonb NOT NULL, PRIMARY KEY(owner_key,seq)
);
CREATE TABLE IF NOT EXISTS pl_link (
 owner_key text REFERENCES pl_pilot, kind text NOT NULL CHECK(kind IN ('flight','qualification','spread')),
 target text NOT NULL, document_id uuid NOT NULL, PRIMARY KEY(owner_key,kind,target,document_id),
 FOREIGN KEY(owner_key,document_id) REFERENCES pl_document(owner_key,id)
);
CREATE TABLE IF NOT EXISTS pl_attestation (
 owner_key text REFERENCES pl_pilot, id uuid NOT NULL, entity uuid NOT NULL, kind text NOT NULL,
 actor text NOT NULL, recorded timestamptz NOT NULL DEFAULT now(), digest text NOT NULL, statement text NOT NULL,
 PRIMARY KEY(owner_key,id)
);
CREATE TABLE IF NOT EXISTS pl_receipt (
 owner_key text REFERENCES pl_pilot, request_id uuid NOT NULL, digest text NOT NULL, result jsonb NOT NULL,
 PRIMARY KEY(owner_key,request_id)
);
CREATE TABLE IF NOT EXISTS pl_recovery (
 owner_key text REFERENCES pl_pilot PRIMARY KEY, digest text NOT NULL, restored_at timestamptz NOT NULL DEFAULT now()
);
