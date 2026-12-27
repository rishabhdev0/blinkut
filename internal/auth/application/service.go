// Package application implements registration, login, and eval JWT issuance.
package application

import (
	"context"
	"errors"
	"fmt"
	"net/mail"
	"strings"

	"github.com/blinkut/blinkut/internal/auth/domain"
	apperr "github.com/blinkut/blinkut/pkg/errors"
	"github.com/google/uuid"
	"golang.org/x/crypto/bcrypt"
)

// Repository persists and retrieves user accounts in auth_db.
type Repository interface {
	CreateUser(ctx context.Context, user domain.User) (domain.User, error)
	GetUserByEmail(ctx context.Context, email string) (domain.User, error)
	GetUserByID(ctx context.Context, id string) (domain.User, error)
}

// TokenIssuer creates signed JWT access tokens.
type TokenIssuer interface {
	Issue(userID, role string) (string, error)
}

// AuthService coordinates shopper authentication and evaluation token generation.
type AuthService struct {
	repo   Repository
	tokens TokenIssuer
}

// NewAuthService constructs an AuthService with its repository and JWT issuer.
func NewAuthService(repo Repository, tokens TokenIssuer) *AuthService {
	return &AuthService{repo: repo, tokens: tokens}
}

// RegisterInput captures fields required to register a shopper account.
type RegisterInput struct {
	Email    string `json:"email"`
	Name     string `json:"name"`
	Password string `json:"password"`
}

// LoginInput captures credentials for email/password login.
type LoginInput struct {
	Email    string `json:"email"`
	Password string `json:"password"`
}

// AuthResult holds the sanitized user profile and issued JWT.
type AuthResult struct {
	User  UserView `json:"user"`
	Token string   `json:"token"`
}

// UserView is the public representation of an authenticated user.
type UserView struct {
	ID    string `json:"id"`
	Email string `json:"email"`
	Name  string `json:"name"`
	Role  string `json:"role"`
}

// EvalUser represents a generated evaluation user and its valid JWT.
type EvalUser struct {
	ID    string `json:"id"`
	Token string `json:"token"`
}

// Register creates a new customer account and returns a signed JWT.
func (s *AuthService) Register(ctx context.Context, in RegisterInput) (AuthResult, error) {
	email := strings.ToLower(strings.TrimSpace(in.Email))
	name := strings.TrimSpace(in.Name)
	if _, err := mail.ParseAddress(email); err != nil || email == "" {
		return AuthResult{}, apperr.BadRequest("INVALID_EMAIL", "A valid email address is required.")
	}
	if len(name) < 2 {
		return AuthResult{}, apperr.BadRequest("INVALID_NAME", "Name must be at least 2 characters.")
	}
	if len(in.Password) < 8 {
		return AuthResult{}, apperr.BadRequest("WEAK_PASSWORD", "Password must be at least 8 characters.")
	}

	hash, err := bcrypt.GenerateFromPassword([]byte(in.Password), bcrypt.DefaultCost)
	if err != nil {
		return AuthResult{}, apperr.Internal(fmt.Errorf("hash password: %w", err))
	}

	created, err := s.repo.CreateUser(ctx, domain.User{
		ID:           "usr_" + uuid.NewString(),
		Email:        email,
		Name:         name,
		PasswordHash: string(hash),
		Role:         domain.RoleCustomer,
	})
	if err != nil {
		return AuthResult{}, err
	}

	token, err := s.tokens.Issue(created.ID, created.Role)
	if err != nil {
		return AuthResult{}, apperr.Internal(fmt.Errorf("issue registration jwt: %w", err))
	}

	return AuthResult{
		User: UserView{
			ID:    created.ID,
			Email: created.Email,
			Name:  created.Name,
			Role:  created.Role,
		},
		Token: token,
	}, nil
}

// Login validates credentials and returns a signed JWT.
func (s *AuthService) Login(ctx context.Context, in LoginInput) (AuthResult, error) {
	email := strings.ToLower(strings.TrimSpace(in.Email))
	if email == "" || in.Password == "" {
		return AuthResult{}, apperr.BadRequest("MISSING_CREDENTIALS", "Email and password are required.")
	}

	user, err := s.repo.GetUserByEmail(ctx, email)
	if err != nil {
		return AuthResult{}, apperr.Unauthorized("INVALID_CREDENTIALS", "Invalid email or password.")
	}
	if err := bcrypt.CompareHashAndPassword([]byte(user.PasswordHash), []byte(in.Password)); err != nil {
		return AuthResult{}, apperr.Unauthorized("INVALID_CREDENTIALS", "Invalid email or password.")
	}

	token, err := s.tokens.Issue(user.ID, user.Role)
	if err != nil {
		return AuthResult{}, apperr.Internal(fmt.Errorf("issue login jwt: %w", err))
	}

	return AuthResult{
		User: UserView{
			ID:    user.ID,
			Email: user.Email,
			Name:  user.Name,
			Role:  user.Role,
		},
		Token: token,
	}, nil
}

// GuestSession creates a customer account with a valid JWT so browser shoppers can reserve and pay immediately.
func (s *AuthService) GuestSession(ctx context.Context, displayName string) (AuthResult, error) {
	name := strings.TrimSpace(displayName)
	if len(name) < 2 {
		name = "Blinkut Shopper"
	}
	id := "usr_shopper_" + uuid.NewString()[:10]
	email := id + "@shopper.blinkut.local"
	hash, err := bcrypt.GenerateFromPassword([]byte(uuid.NewString()), bcrypt.DefaultCost)
	if err != nil {
		return AuthResult{}, apperr.Internal(fmt.Errorf("hash guest password: %w", err))
	}

	created, err := s.repo.CreateUser(ctx, domain.User{
		ID:           id,
		Email:        email,
		Name:         name,
		PasswordHash: string(hash),
		Role:         domain.RoleCustomer,
	})
	if err != nil {
		return AuthResult{}, err
	}

	token, err := s.tokens.Issue(created.ID, created.Role)
	if err != nil {
		return AuthResult{}, apperr.Internal(fmt.Errorf("issue guest jwt: %w", err))
	}
	return AuthResult{
		User: UserView{
			ID:    created.ID,
			Email: created.Email,
			Name:  created.Name,
			Role:  created.Role,
		},
		Token: token,
	}, nil
}

// EnsureAdmin creates an idempotent admin operator account when not already present.
func (s *AuthService) EnsureAdmin(ctx context.Context, email, name, password string) error {
	normEmail := strings.ToLower(strings.TrimSpace(email))
	if _, err := mail.ParseAddress(normEmail); err != nil || normEmail == "" {
		return fmt.Errorf("ensure admin: invalid email")
	}
	if len(password) < 8 {
		return fmt.Errorf("ensure admin: password must be at least 8 characters")
	}
	if strings.TrimSpace(name) == "" {
		name = "Blinkut Ops Admin"
	}

	existing, err := s.repo.GetUserByEmail(ctx, normEmail)
	if err == nil {
		if existing.Role != domain.RoleAdmin {
			return fmt.Errorf("ensure admin: account %s exists with non-admin role %s", normEmail, existing.Role)
		}
		return nil
	}
	var appErr *apperr.AppError
	if !errors.As(err, &appErr) || appErr.Code != "USER_NOT_FOUND" {
		return fmt.Errorf("ensure admin lookup: %w", err)
	}

	hash, err := bcrypt.GenerateFromPassword([]byte(password), bcrypt.DefaultCost)
	if err != nil {
		return fmt.Errorf("ensure admin hash password: %w", err)
	}
	_, err = s.repo.CreateUser(ctx, domain.User{
		ID:           "usr_admin_" + uuid.NewString()[:8],
		Email:        normEmail,
		Name:         strings.TrimSpace(name),
		PasswordHash: string(hash),
		Role:         domain.RoleAdmin,
	})
	if err != nil {
		var conflict *apperr.AppError
		if errors.As(err, &conflict) && conflict.Code == "EMAIL_ALREADY_EXISTS" {
			return nil
		}
		return fmt.Errorf("ensure admin create user: %w", err)
	}
	return nil
}

// IssueEvalUsers mints JWT tokens for count ephemeral evaluation users.
func (s *AuthService) IssueEvalUsers(count int) ([]EvalUser, error) {
	if count < 0 || count > 20000 {
		return nil, apperr.BadRequest("INVALID_USER_COUNT", "users must be between 0 and 20000.")
	}
	users := make([]EvalUser, 0, count)
	for i := 1; i <= count; i++ {
		id := fmt.Sprintf("user_%d_%s", i, uuid.NewString()[:8])
		token, err := s.tokens.Issue(id, domain.RoleCustomer)
		if err != nil {
			return nil, apperr.Internal(fmt.Errorf("issue eval token for %s: %w", id, err))
		}
		users = append(users, EvalUser{ID: id, Token: token})
	}
	return users, nil
}
