package auth_test

import (
	"testing"
	"time"

	"github.com/blinkut/blinkut/pkg/auth"
)

func TestTokenManagerIssueAndVerify(t *testing.T) {
	mgr, err := auth.NewTokenManager("super_secret_key_for_tests_1234", time.Hour)
	if err != nil {
		t.Fatalf("NewTokenManager: %v", err)
	}

	tok, err := mgr.Issue("user_42", "customer")
	if err != nil {
		t.Fatalf("Issue: %v", err)
	}

	claims, err := mgr.Verify(tok)
	if err != nil {
		t.Fatalf("Verify: %v", err)
	}
	if claims.UserID != "user_42" || claims.Role != "customer" {
		t.Fatalf("unexpected claims: %+v", claims)
	}

	otherMgr, err := auth.NewTokenManager("another_secret_key_for_tests_99", time.Hour)
	if err != nil {
		t.Fatalf("NewTokenManager other: %v", err)
	}
	if _, err := otherMgr.Verify(tok); err == nil {
		t.Fatal("expected verification with wrong secret to fail")
	}
}
