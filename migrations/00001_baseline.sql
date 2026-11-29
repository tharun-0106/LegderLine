-- Baseline migration. goose refuses to run against an empty migrations
-- directory, so this no-op gives `make migrate` something to apply before the
-- first real schema arrives in M1.

-- +goose Up
SELECT 1;

-- +goose Down
SELECT 1;
