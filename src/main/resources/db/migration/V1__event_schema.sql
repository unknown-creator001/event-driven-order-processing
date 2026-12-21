-- Orders and outbox must commit together.
CREATE TABLE orders (
  id uuid PRIMARY KEY,
  reference varchar(80) NOT NULL,
  status varchar(20) NOT NULL CHECK (status IN ('ACCEPTED','PROCESSED'))
);
CREATE TABLE outbox (
  id uuid PRIMARY KEY,
  order_id uuid NOT NULL REFERENCES orders(id),
  payload text NOT NULL,
  created_at timestamptz NOT NULL DEFAULT now(),
  published_at timestamptz
);
CREATE INDEX idx_outbox_pending ON outbox(created_at) WHERE published_at IS NULL;

-- Inbox deduplication and business effects commit together.
CREATE TABLE processed_events (
  event_id uuid PRIMARY KEY,
  processed_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE fulfillment_jobs (
  order_id uuid PRIMARY KEY REFERENCES orders(id),
  created_at timestamptz NOT NULL DEFAULT now()
);
