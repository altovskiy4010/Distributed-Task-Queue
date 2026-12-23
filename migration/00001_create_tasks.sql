-- +goose Up
CREATE TABLE tasks (
    id UUID PRIMARY KEY,
    type TEXT NOT NULL,
    payload JSONB NOT NULL,
    status TEXT NOT NULL DEFAULT 'pending',
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    started_at TIMESTAMPTZ,
    finished_at TIMESTAMPTZ,
    error TEXT NOT NULL DEFAULT '',
    CONSTRAINT valid_status CHECK (
        status IN ('pending', 'running', 'completed', 'failed')
    )
);

-- +goose Down
DROP TABLE tasks;
