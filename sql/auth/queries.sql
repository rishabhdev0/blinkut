-- name: CreateUser :one
INSERT INTO users (id, email, name, password_hash, role)
VALUES ($1, $2, $3, $4, $5)
RETURNING id, email, name, password_hash, role, created_at;

-- name: GetUserByEmail :one
SELECT id, email, name, password_hash, role, created_at
FROM users
WHERE email = $1;

-- name: GetUserByID :one
SELECT id, email, name, password_hash, role, created_at
FROM users
WHERE id = $1;
