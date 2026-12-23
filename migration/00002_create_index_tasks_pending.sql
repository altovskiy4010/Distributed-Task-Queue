-- +goose Up
CREATE INDEX idx_tasks_status_pending on tasks (created_at, id)
where
    status = 'pending';

-- +goose Down
DROP INDEX IF EXISTS idx_tasks_status_pending;
