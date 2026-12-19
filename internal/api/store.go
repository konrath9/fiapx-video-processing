package api

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"fiapx/internal/queue"
)

var (
	ErrNaoEncontrado = errors.New("não encontrado")
	ErrEmailEmUso    = errors.New("e-mail já cadastrado")
)

type Usuario struct {
	ID        string
	Email     string
	SenhaHash string
}

type Video struct {
	ID           string       `json:"id"`
	NomeArquivo  string       `json:"nome_arquivo"`
	Status       queue.Status `json:"status"`
	Frames       *int         `json:"frames,omitempty"`
	Erro         *string      `json:"erro,omitempty"`
	CriadoEm     time.Time    `json:"criado_em"`
	AtualizadoEm time.Time    `json:"atualizado_em"`
	DownloadURL  string       `json:"download_url,omitempty"`
	ZipPath      *string      `json:"-"`
}

// Store existe como interface só para os testes dos handlers usarem um fake em memória.
type Store interface {
	CriarUsuario(ctx context.Context, email, senhaHash string) error
	UsuarioPorEmail(ctx context.Context, email string) (Usuario, error)
	CriarVideo(ctx context.Context, usuarioID, nome string) (string, error)
	ListarVideos(ctx context.Context, usuarioID string) ([]Video, error)
	BuscarVideo(ctx context.Context, usuarioID, id string) (Video, error)
	// AtualizarVideo aplica um resultado do worker e devolve e-mail do dono e nome do arquivo.
	AtualizarVideo(ctx context.Context, r queue.ResultadoVideo) (email, nome string, err error)
	MarcarPublicado(ctx context.Context, id string) error
	// NaoPublicados devolve vídeos PENDENTE criados antes de `antes` que ainda não chegaram à fila.
	NaoPublicados(ctx context.Context, antes time.Time) ([]Video, error)
}

type PgStore struct{ DB *pgxpool.Pool }

func (s *PgStore) CriarUsuario(ctx context.Context, email, senhaHash string) error {
	_, err := s.DB.Exec(ctx, `INSERT INTO usuarios (email, senha_hash) VALUES ($1, $2)`, email, senhaHash)
	if codigoPg(err) == "23505" { // unique_violation
		return ErrEmailEmUso
	}
	return err
}

func (s *PgStore) UsuarioPorEmail(ctx context.Context, email string) (Usuario, error) {
	var u Usuario
	err := s.DB.QueryRow(ctx, `SELECT id, email, senha_hash FROM usuarios WHERE email = $1`, email).
		Scan(&u.ID, &u.Email, &u.SenhaHash)
	return u, traduzir(err)
}

func (s *PgStore) CriarVideo(ctx context.Context, usuarioID, nome string) (string, error) {
	var id string
	err := s.DB.QueryRow(ctx,
		`INSERT INTO videos (usuario_id, nome_arquivo, status) VALUES ($1, $2, 'PENDENTE') RETURNING id`,
		usuarioID, nome).Scan(&id)
	return id, err
}

const colunasVideo = `id, nome_arquivo, status, frames, erro, zip_path, criado_em, atualizado_em`

func scanVideo(row pgx.Row) (Video, error) {
	var v Video
	err := row.Scan(&v.ID, &v.NomeArquivo, &v.Status, &v.Frames, &v.Erro, &v.ZipPath, &v.CriadoEm, &v.AtualizadoEm)
	return v, err
}

func (s *PgStore) ListarVideos(ctx context.Context, usuarioID string) ([]Video, error) {
	return coletar(s.DB.Query(ctx,
		`SELECT `+colunasVideo+` FROM videos WHERE usuario_id = $1 ORDER BY criado_em DESC`, usuarioID))
}

func (s *PgStore) MarcarPublicado(ctx context.Context, id string) error {
	_, err := s.DB.Exec(ctx, `UPDATE videos SET publicado_em = now() WHERE id = $1`, id)
	return err
}

func (s *PgStore) NaoPublicados(ctx context.Context, antes time.Time) ([]Video, error) {
	return coletar(s.DB.Query(ctx, `SELECT `+colunasVideo+` FROM videos
		WHERE publicado_em IS NULL AND status = 'PENDENTE' AND criado_em < $1
		ORDER BY criado_em LIMIT 100`, antes))
}

func coletar(rows pgx.Rows, err error) ([]Video, error) {
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	videos := []Video{}
	for rows.Next() {
		v, err := scanVideo(rows)
		if err != nil {
			return nil, err
		}
		videos = append(videos, v)
	}
	return videos, rows.Err()
}

func (s *PgStore) BuscarVideo(ctx context.Context, usuarioID, id string) (Video, error) {
	v, err := scanVideo(s.DB.QueryRow(ctx,
		`SELECT `+colunasVideo+` FROM videos WHERE id = $1 AND usuario_id = $2`, id, usuarioID))
	return v, traduzir(err)
}

// AtualizarVideo nunca mexe em vídeo já CONCLUIDO/ERRO: se o RabbitMQ reentregar
// uma mensagem antiga, o status final não volta para PROCESSANDO.
func (s *PgStore) AtualizarVideo(ctx context.Context, r queue.ResultadoVideo) (string, string, error) {
	var email, nome string
	err := s.DB.QueryRow(ctx, `
		UPDATE videos v
		   SET status = $2, zip_path = NULLIF($3, ''), frames = NULLIF($4, 0), erro = NULLIF($5, ''),
		       atualizado_em = now()
		  FROM usuarios u
		 WHERE v.id = $1 AND u.id = v.usuario_id AND v.status NOT IN ('CONCLUIDO', 'ERRO')
		RETURNING u.email, v.nome_arquivo`,
		r.VideoID, r.Status, r.ZipPath, r.Frames, r.Erro).Scan(&email, &nome)
	return email, nome, traduzir(err)
}

func traduzir(err error) error {
	// 22P02 = id que não é UUID válido: para quem chamou, é só "não existe".
	if errors.Is(err, pgx.ErrNoRows) || codigoPg(err) == "22P02" {
		return ErrNaoEncontrado
	}
	return err
}

func codigoPg(err error) string {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		return pgErr.Code
	}
	return ""
}
