CREATE TABLE IF NOT EXISTS prices (
    id serial primary key,
    symbol text,
    price float,
    extracted_time timestamptz DEFAULT CURRENT_TIMESTAMP
)