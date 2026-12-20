CREATE SCHEMA staging;
CREATE TABLE staging.events (
    business_day date NOT NULL,
    event_id text NOT NULL,
    order_id text NOT NULL,
    kind text NOT NULL CHECK (kind IN ('order', 'payment')),
    amount_minor bigint NOT NULL CHECK (amount_minor > 0),
    currency text NOT NULL CHECK (currency ~ '^[A-Z]{3}$'),
    PRIMARY KEY (business_day, event_id)
);
CREATE TABLE staging.runs (
    business_day date PRIMARY KEY,
    offset_window jsonb NOT NULL,
    kafka_records bigint NOT NULL,
    input_events bigint NOT NULL,
    unique_events bigint NOT NULL,
    CHECK (kafka_records >= input_events AND input_events >= unique_events)
);