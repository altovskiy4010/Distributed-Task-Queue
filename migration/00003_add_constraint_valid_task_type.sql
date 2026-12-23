-- +goose Up
ALTER TABLE tasks
ADD CONSTRAINT valid_task_type CHECK (btrim(type) != '');

-- +goose Down
ALTER TABLE task
DROP CONSTRAINT valid_task_type;
