package api

import (
	"context"
	"net/http"
	"strings"
	"time"

	"github.com/golang-jwt/jwt/v5"
)

type Auth struct {
	Segredo  []byte
	Validade time.Duration
}

type chaveUsuario struct{}

func (a Auth) GerarToken(usuarioID string) (string, error) {
	agora := time.Now()
	claims := jwt.RegisteredClaims{
		Subject:   usuarioID,
		IssuedAt:  jwt.NewNumericDate(agora),
		ExpiresAt: jwt.NewNumericDate(agora.Add(a.Validade)),
	}
	return jwt.NewWithClaims(jwt.SigningMethodHS256, claims).SignedString(a.Segredo)
}

// Exigir só deixa passar requisição com "Authorization: Bearer <jwt>" válido
// e coloca o id do usuário no contexto.
func (a Auth) Exigir(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		token, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
		if !ok {
			responderErro(w, http.StatusUnauthorized, "token ausente")
			return
		}
		var claims jwt.RegisteredClaims
		_, err := jwt.ParseWithClaims(token, &claims,
			func(*jwt.Token) (any, error) { return a.Segredo, nil },
			jwt.WithValidMethods([]string{"HS256"}), // impede o ataque do alg "none"
			jwt.WithExpirationRequired(),
		)
		if err != nil || claims.Subject == "" {
			responderErro(w, http.StatusUnauthorized, "token inválido")
			return
		}
		next(w, r.WithContext(context.WithValue(r.Context(), chaveUsuario{}, claims.Subject)))
	}
}

func usuarioID(r *http.Request) string {
	id, _ := r.Context().Value(chaveUsuario{}).(string)
	return id
}
