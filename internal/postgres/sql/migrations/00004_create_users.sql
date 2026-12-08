-- +goose Up
CREATE TABLE users (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    issuer text NOT NULL CHECK (issuer <> ''),
    subject text NOT NULL CHECK (subject <> ''),
    email text NOT NULL,
    email_verified boolean NOT NULL,
    name text NOT NULL,
    UNIQUE (issuer, subject)
);

-- +goose Down
DROP TABLE users;
