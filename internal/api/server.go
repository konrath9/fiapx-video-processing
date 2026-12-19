package api

import (
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"mime"
	"mime/multipart"
	"net/http"
	"net/mail"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"golang.org/x/crypto/bcrypt"

	"fiapx/internal/queue"
)

//go:embed index.html
var paginaInicial []byte

var (
	duracaoHTTP = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name: "http_requisicao_segundos",
		Help: "Latência das requisições HTTP da API.",
	}, []string{"rota", "status"})
	videosEnviados = promauto.NewCounter(prometheus.CounterOpts{
		Name: "videos_enviados_total",
		Help: "Vídeos aceitos e colocados na fila.",
	})
)

var extensoesValidas = []string{".mp4", ".avi", ".mov", ".mkv", ".wmv", ".flv", ".webm"}

type Publisher interface {
	Publish(ctx context.Context, fila string, v any) error
}

type Server struct {
	Store         Store
	Fila          Publisher
	Auth          Auth
	DataDir       string
	MaxUploadByte int64
}

func (s *Server) Routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /{$}", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.Write(paginaInicial)
	})
	mux.HandleFunc("POST /usuarios", s.cadastrar)
	mux.HandleFunc("POST /login", s.login)
	mux.HandleFunc("POST /videos", s.Auth.Exigir(s.enviarVideos))
	mux.HandleFunc("GET /videos", s.Auth.Exigir(s.listarVideos))
	mux.HandleFunc("GET /videos/{id}/download", s.Auth.Exigir(s.baixarZip))
	mux.HandleFunc("GET /health", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	mux.Handle("GET /metrics", promhttp.Handler())
	return medir(mux)
}

type credenciais struct {
	Email string `json:"email"`
	Senha string `json:"senha"`
}

func lerCredenciais(r *http.Request) (credenciais, bool) {
	var c credenciais
	if err := json.NewDecoder(io.LimitReader(r.Body, 1<<16)).Decode(&c); err != nil {
		return c, false
	}
	c.Email = strings.ToLower(strings.TrimSpace(c.Email))
	return c, true
}

func (s *Server) cadastrar(w http.ResponseWriter, r *http.Request) {
	c, ok := lerCredenciais(r)
	if _, err := mail.ParseAddress(c.Email); !ok || err != nil || len(c.Senha) < 8 || len(c.Senha) > 72 {
		responderErro(w, http.StatusBadRequest, "informe um e-mail válido e uma senha de 8 a 72 caracteres")
		return
	}
	hash, err := bcrypt.GenerateFromPassword([]byte(c.Senha), bcrypt.DefaultCost)
	if err != nil {
		falhaInterna(w, err)
		return
	}
	switch err := s.Store.CriarUsuario(r.Context(), c.Email, string(hash)); {
	case errors.Is(err, ErrEmailEmUso):
		responderErro(w, http.StatusConflict, err.Error())
	case err != nil:
		falhaInterna(w, err)
	default:
		w.WriteHeader(http.StatusCreated)
	}
}

func (s *Server) login(w http.ResponseWriter, r *http.Request) {
	c, ok := lerCredenciais(r)
	if !ok {
		responderErro(w, http.StatusBadRequest, "corpo inválido")
		return
	}
	u, err := s.Store.UsuarioPorEmail(r.Context(), c.Email)
	if err != nil && !errors.Is(err, ErrNaoEncontrado) {
		falhaInterna(w, err)
		return
	}
	// Mesma resposta para e-mail inexistente e senha errada: não revela quais e-mails existem.
	if err != nil || bcrypt.CompareHashAndPassword([]byte(u.SenhaHash), []byte(c.Senha)) != nil {
		responderErro(w, http.StatusUnauthorized, "e-mail ou senha inválidos")
		return
	}
	token, err := s.Auth.GerarToken(u.ID)
	if err != nil {
		falhaInterna(w, err)
		return
	}
	responderJSON(w, http.StatusOK, map[string]string{"token": token})
}

// enviarVideos aceita um ou mais arquivos no campo "video" e responde 202 assim
// que cada um está salvo e na fila. O processamento acontece nos workers.
func (s *Server) enviarVideos(w http.ResponseWriter, r *http.Request) {
	r.Body = http.MaxBytesReader(w, r.Body, s.MaxUploadByte)
	if err := r.ParseMultipartForm(32 << 20); err != nil {
		responderErro(w, http.StatusBadRequest, "envie os vídeos como multipart/form-data no campo \"video\" (limite "+strconv.FormatInt(s.MaxUploadByte>>20, 10)+" MB)")
		return
	}
	defer r.MultipartForm.RemoveAll()

	arquivos := r.MultipartForm.File["video"]
	if len(arquivos) == 0 {
		responderErro(w, http.StatusBadRequest, "nenhum arquivo no campo \"video\"")
		return
	}
	for _, fh := range arquivos {
		if !slices.Contains(extensoesValidas, strings.ToLower(filepath.Ext(fh.Filename))) {
			responderErro(w, http.StatusBadRequest, "formato não suportado: "+fh.Filename+" (use "+strings.Join(extensoesValidas, ", ")+")")
			return
		}
	}

	aceitos := make([]Video, 0, len(arquivos))
	for _, fh := range arquivos {
		v, err := s.receber(r.Context(), usuarioID(r), fh)
		if err != nil {
			slog.Error("falha ao enfileirar vídeo", "arquivo", fh.Filename, "erro", err)
			// Os anteriores já estão na fila; o cliente vê quais pela listagem.
			responderErro(w, http.StatusServiceUnavailable, "não foi possível enfileirar "+fh.Filename+", tente novamente")
			return
		}
		aceitos = append(aceitos, v)
	}
	responderJSON(w, http.StatusAccepted, aceitos)
}

func (s *Server) receber(ctx context.Context, usuario string, fh *multipart.FileHeader) (Video, error) {
	nome := filepath.Base(fh.Filename)
	id, err := s.Store.CriarVideo(ctx, usuario, nome)
	if err != nil {
		return Video{}, err
	}
	caminho := caminhoUpload(id, nome)
	if err := salvar(fh, filepath.Join(s.DataDir, caminho)); err != nil {
		s.marcarErro(ctx, id, err)
		return Video{}, err
	}
	// Daqui em diante o vídeo está salvo (linha no banco + arquivo): se a fila falhar,
	// a outbox (RepublicarPendentes) entrega depois. Por isso a resposta é 202 mesmo assim.
	if err := s.publicar(ctx, id, caminho); err != nil {
		slog.Warn("vídeo aceito mas não publicado; a outbox tenta de novo", "video_id", id, "erro", err)
	}
	videosEnviados.Inc()
	agora := time.Now()
	return Video{ID: id, NomeArquivo: nome, Status: queue.Pendente, CriadoEm: agora, AtualizadoEm: agora}, nil
}

// No disco o arquivo leva o id, nunca o nome enviado pelo usuário (evita path traversal).
func caminhoUpload(id, nome string) string {
	return filepath.ToSlash(filepath.Join("uploads", id+strings.ToLower(filepath.Ext(nome))))
}

func (s *Server) marcarErro(ctx context.Context, id string, causa error) {
	r := queue.ResultadoVideo{VideoID: id, Status: queue.Erro, Erro: "falha ao receber o arquivo: " + causa.Error()}
	if _, _, err := s.Store.AtualizarVideo(ctx, r); err != nil {
		slog.Error("falha ao marcar vídeo com erro", "video_id", id, "erro", err)
	}
}

func salvar(fh *multipart.FileHeader, destino string) error {
	src, err := fh.Open()
	if err != nil {
		return err
	}
	defer src.Close()
	if err := os.MkdirAll(filepath.Dir(destino), 0o755); err != nil {
		return err
	}
	dst, err := os.Create(destino)
	if err != nil {
		return err
	}
	if _, err := io.Copy(dst, src); err != nil {
		dst.Close()
		return err
	}
	return dst.Close()
}

func (s *Server) listarVideos(w http.ResponseWriter, r *http.Request) {
	videos, err := s.Store.ListarVideos(r.Context(), usuarioID(r))
	if err != nil {
		falhaInterna(w, err)
		return
	}
	for i := range videos {
		if videos[i].Status == queue.Concluido {
			videos[i].DownloadURL = "/videos/" + videos[i].ID + "/download"
		}
	}
	responderJSON(w, http.StatusOK, videos)
}

func (s *Server) baixarZip(w http.ResponseWriter, r *http.Request) {
	v, err := s.Store.BuscarVideo(r.Context(), usuarioID(r), r.PathValue("id"))
	switch {
	case errors.Is(err, ErrNaoEncontrado):
		responderErro(w, http.StatusNotFound, "vídeo não encontrado")
		return
	case err != nil:
		falhaInterna(w, err)
		return
	case v.Status != queue.Concluido || v.ZipPath == nil:
		responderErro(w, http.StatusConflict, "vídeo ainda não está pronto (status "+string(v.Status)+")")
		return
	}
	nome := strings.TrimSuffix(v.NomeArquivo, filepath.Ext(v.NomeArquivo)) + "_frames.zip"
	w.Header().Set("Content-Type", "application/zip")
	w.Header().Set("Content-Disposition", mime.FormatMediaType("attachment", map[string]string{"filename": nome}))
	http.ServeFile(w, r, filepath.Join(s.DataDir, *v.ZipPath))
}

func responderJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(v)
}

func responderErro(w http.ResponseWriter, status int, msg string) {
	responderJSON(w, status, map[string]string{"erro": msg})
}

func falhaInterna(w http.ResponseWriter, err error) {
	slog.Error("erro interno", "erro", err)
	responderErro(w, http.StatusInternalServerError, "erro interno")
}

type statusWriter struct {
	http.ResponseWriter
	status int
}

func (s *statusWriter) WriteHeader(code int) {
	s.status = code
	s.ResponseWriter.WriteHeader(code)
}

// medir registra latência por rota (padrão do mux, não a URL crua, para não explodir a cardinalidade).
func medir(next *http.ServeMux) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		inicio := time.Now()
		sw := &statusWriter{ResponseWriter: w, status: http.StatusOK}
		next.ServeHTTP(sw, r)
		rota := r.Pattern // o ServeMux preenche ao rotear
		if rota == "" {
			rota = "sem_rota"
		}
		duracaoHTTP.WithLabelValues(rota, strconv.Itoa(sw.status)).Observe(time.Since(inicio).Seconds())
	})
}
