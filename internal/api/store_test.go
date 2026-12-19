package api

import (
	"context"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"fiapx/internal/queue"
)

// Teste de integração: roda só com TEST_DATABASE_URL (o CI sobe um Postgres para isso).
func pgStore(t *testing.T) *PgStore {
	t.Helper()
	url := os.Getenv("TEST_DATABASE_URL")
	if url == "" {
		t.Skip("TEST_DATABASE_URL não definida")
	}
	ctx := context.Background()
	db, err := pgxpool.New(ctx, url)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(db.Close)
	script, err := os.ReadFile("../../db/init.sql")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(ctx, string(script)); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(ctx, `TRUNCATE usuarios CASCADE`); err != nil {
		t.Fatal(err)
	}
	return &PgStore{DB: db}
}

func TestPgStoreFluxoCompleto(t *testing.T) {
	s := pgStore(t)
	ctx := context.Background()

	if err := s.CriarUsuario(ctx, "ana@exemplo.com", "hash"); err != nil {
		t.Fatal(err)
	}
	if err := s.CriarUsuario(ctx, "ana@exemplo.com", "hash"); !errors.Is(err, ErrEmailEmUso) {
		t.Fatalf("esperado ErrEmailEmUso, veio %v", err)
	}
	if _, err := s.UsuarioPorEmail(ctx, "ninguem@exemplo.com"); !errors.Is(err, ErrNaoEncontrado) {
		t.Fatalf("esperado ErrNaoEncontrado, veio %v", err)
	}
	ana, err := s.UsuarioPorEmail(ctx, "ana@exemplo.com")
	if err != nil {
		t.Fatal(err)
	}

	id, err := s.CriarVideo(ctx, ana.ID, "ferias.mp4")
	if err != nil {
		t.Fatal(err)
	}
	contem := func() bool {
		pendentes, err := s.NaoPublicados(ctx, time.Now().Add(time.Minute))
		if err != nil {
			t.Fatal(err)
		}
		for _, p := range pendentes {
			if p.ID == id {
				return true
			}
		}
		return false
	}
	if !contem() {
		t.Fatal("vídeo recém-criado deveria estar na outbox")
	}
	if err := s.MarcarPublicado(ctx, id); err != nil || contem() {
		t.Fatalf("vídeo publicado deveria sair da outbox (err=%v)", err)
	}
	if _, err := s.BuscarVideo(ctx, ana.ID, "nao-e-uuid"); !errors.Is(err, ErrNaoEncontrado) {
		t.Fatalf("id inválido deveria ser ErrNaoEncontrado, veio %v", err)
	}

	email, nome, err := s.AtualizarVideo(ctx, queue.ResultadoVideo{VideoID: id, Status: queue.Processando})
	if err != nil || email != "ana@exemplo.com" || nome != "ferias.mp4" {
		t.Fatalf("atualizar PROCESSANDO: %q %q %v", email, nome, err)
	}
	if _, _, err := s.AtualizarVideo(ctx, queue.ResultadoVideo{VideoID: id, Status: queue.Concluido, ZipPath: "outputs/x.zip", Frames: 3}); err != nil {
		t.Fatal(err)
	}
	// Reentrega atrasada não pode tirar o vídeo de CONCLUIDO.
	if _, _, err := s.AtualizarVideo(ctx, queue.ResultadoVideo{VideoID: id, Status: queue.Processando}); !errors.Is(err, ErrNaoEncontrado) {
		t.Fatalf("status final deveria ser imutável, veio %v", err)
	}

	v, err := s.BuscarVideo(ctx, ana.ID, id)
	if err != nil {
		t.Fatal(err)
	}
	if v.Status != queue.Concluido || v.Frames == nil || *v.Frames != 3 || v.ZipPath == nil || v.Erro != nil {
		t.Fatalf("vídeo inesperado: %+v", v)
	}

	lista, err := s.ListarVideos(ctx, ana.ID)
	if err != nil || len(lista) != 1 {
		t.Fatalf("listagem: %d %v", len(lista), err)
	}
	if outros, _ := s.ListarVideos(ctx, "00000000-0000-0000-0000-000000000000"); len(outros) != 0 {
		t.Fatal("outro usuário não pode ver os vídeos da ana")
	}
}
