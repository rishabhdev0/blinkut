// Package postgres implements auth_db persistence using sqlc and pgx.
package postgres

import (
	"context"
	"errors"
	"fmt"

	"github.com/blinkut/blinkut/internal/auth/domain"
	"github.com/blinkut/blinkut/internal/auth/repository/postgres/sqlcdb"
	apperr "github.com/blinkut/blinkut/pkg/errors"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Store persists user accounts in auth_db.
type Store struct {
	pool *pgxpool.Pool
	q    *sqlcdb.Queries
}

// NewStore constructs a PostgreSQL-backed auth Store.
func NewStore(pool *pgxpool.Pool) *Store {
	return &Store{
		pool: pool,
		q:    sqlcdb.New(pool),
	}
}

// CreateUser inserts a new user and maps unique email conflicts to 409 Conflict.
func (s *Store) CreateUser(ctx context.Context, user domain.User) (domain.User, error) {
	row, err := s.q.CreateUser(ctx, sqlcdb.CreateUserParams{
		ID:           user.ID,
		Email:        user.Email,
		Name:         user.Name,
		PasswordHash: user.PasswordHash,
		Role:         user.Role,
	})
	if err != nil {
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code == "23505" {
			return domain.User{}, apperr.Conflict("EMAIL_ALREADY_EXISTS", "An account with this email already exists.")
		}
		return domain.User{}, fmt.Errorf("create user: %w", err)
	}
	return toDomainUser(row), nil
}

// GetUserByEmail fetches a user account by normalized email.
func (s *Store) GetUserByEmail(ctx context.Context, email string) (domain.User, error) {
	row, err := s.q.GetUserByEmail(ctx, email)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return domain.User{}, apperr.NotFound("USER_NOT_FOUND", "User not found.")
		}
		return domain.User{}, fmt.Errorf("get user by email: %w", err)
	}
	return toDomainUser(row), nil
}

// GetUserByID fetches a user account by user ID.
func (s *Store) GetUserByID(ctx context.Context, id string) (domain.User, error) {
	row, err := s.q.GetUserByID(ctx, id)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return domain.User{}, apperr.NotFound("USER_NOT_FOUND", "User not found.")
		}
		return domain.User{}, fmt.Errorf("get user by id: %w", err)
	}
	return toDomainUser(row), nil
}

func toDomainUser(row sqlcdb.User) domain.User {
	return domain.User{
		ID:           row.ID,
		Email:        row.Email,
		Name:         row.Name,
		PasswordHash: row.PasswordHash,
		Role:         row.Role,
		CreatedAt:    row.CreatedAt,
	}
}
