package auth

import (
	"context"
	"errors"
	"testing"
)

// A lookup that fails must be reported as unavailable. Reporting it as an
// invalid credential makes the caller count it toward a lockout.
func TestLookupFailureIsNotAnInvalidCredential(t *testing.T) {
	t.Parallel()
	db := openAuthTestDB(t)
	clients, err := NewClientAuthenticator(db.SQL)
	if err != nil {
		t.Fatal(err)
	}
	tokens, err := NewManagementTokenAuthenticatorWithHasher(db.SQL, BcryptHasher{})
	if err != nil {
		t.Fatal(err)
	}
	key, err := GenerateKeyWithHasher(BcryptHasher{})
	if err != nil {
		t.Fatal(err)
	}
	token, err := GenerateManagementTokenWithHasher(BcryptHasher{})
	if err != nil {
		t.Fatal(err)
	}
	if _, ok, available := clients.AuthenticateContext(context.Background(), key.Plaintext); ok || !available {
		t.Fatalf("unknown key: ok=%v available=%v, want an invalid key", ok, available)
	}
	db.Close()
	if _, ok, available := clients.AuthenticateContext(context.Background(), key.Plaintext); ok || available {
		t.Errorf("failed lookup: ok=%v available=%v, want unavailable", ok, available)
	}
	if _, err := tokens.AuthenticateContext(context.Background(), token.Plaintext); !errors.Is(err, ErrAuthUnavailable) {
		t.Errorf("failed token lookup error = %v, want ErrAuthUnavailable", err)
	}
}
