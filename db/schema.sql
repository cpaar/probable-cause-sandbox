CREATE TABLE IF NOT EXISTS orders (
  order_id    uuid PRIMARY KEY,
  customer_id text NOT NULL,
  amount_cents integer NOT NULL,
  currency    text NOT NULL,
  region      text NOT NULL,
  created_at  timestamptz NOT NULL,
  stored_at   timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS orders_created_at ON orders (created_at);
