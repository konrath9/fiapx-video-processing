package api

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"fiapx/internal/queue"
)

// ---- fakes ----

type fakeStore struct {
	mu       sync.Mutex
	usuarios map[string]Usuario // por e-mail
	videos   map[string]*Video
	donos    map[string]string // video -> usuario
	pubs     map[string]bool   // video -> publicado na fila
	seq      int
}

func novoFakeStore() *fakeStore {
	return &fakeStore{usuarios: map[string]Usuario{}, videos: map[string]*Video{}, donos: map[string]string{}, pubs: map[string]bool{}}
}

func (f *fakeStore) CriarUsuario(_ context.Context, email, hash string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if _, ok := f.usuarios[email]; ok {
		return ErrEmailEmUso
	}
	f.seq++
	f.usuarios[email] = Usuario{ID: fmt.Sprintf("u%d", f.seq), Email: email, SenhaHash: hash}
	return nil
}

func (f *fakeStore) UsuarioPorEmail(_ context.Context, email string) (Usuario, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	u, ok := f.usuarios[email]
	if !ok {
		return Usuario{}, ErrNaoEncontrado
	}
	return u, nil
}

func (f *fakeStore) CriarVideo(_ context.Context, usuarioID, nome string) (string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.seq++
	id := fmt.Sprintf("v%d", f.seq)
	f.videos[id] = &Video{ID: id, NomeArquivo: nome, Status: queue.Pendente, CriadoEm: time.Now()}
	f.donos[id] = usuarioID
	return id, nil
}

func (f *fakeStore) ListarVideos(_ context.Context, usuarioID string) ([]Video, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := []Video{}
	for id, v := range f.videos {
		if f.donos[id] == usuarioID {
			out = append(out, *v)
		}
	}
	return out, nil
}

func (f *fakeStore) BuscarVideo(_ context.Context, usuarioID, id string) (Video, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	v, ok := f.videos[id]
	if !ok || f.donos[id] != usuarioID {
		return Video{}, ErrNaoEncontrado
	}
	return *v, nil
}

func (f *fakeStore) AtualizarVideo(_ context.Context, r queue.ResultadoVideo) (string, string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	v, ok := f.videos[r.VideoID]
	if !ok || v.Status == queue.Concluido || v.Status == queue.Erro {
		return "", "", ErrNaoEncontrado
	}
	v.Status = r.Status
	if r.ZipPath != "" {
		v.ZipPath = &r.ZipPath
	}
	if r.Erro != "" {
		v.Erro = &r.Erro
	}
	for email, u := range f.usuarios {
		if u.ID == f.donos[r.VideoID] {
			return email, v.NomeArquivo, nil
		}
	}
	return "", v.NomeArquivo, nil
}

func (f *fakeStore) MarcarPublicado(_ context.Context, id string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.pubs[id] = true
	return nil
}

func (f *fakeStore) NaoPublicados(_ context.Context, antes time.Time) ([]Video, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := []Video{}
	for id, v := range f.videos {
		if !f.pubs[id] && v.Status == queue.Pendente && !v.CriadoEm.After(antes) {
			out = append(out, *v)
		}
	}
	return out, nil
}

type fakeFila struct {
	mu   sync.Mutex
	msgs []queue.ProcessarVideo
	err  error
}

func (f *fakeFila) Publish(_ context.Context, _ string, v any) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.err != nil {
		return f.err
	}
	f.msgs = append(f.msgs, v.(queue.ProcessarVideo))
	return nil
}

// ---- helpers ----

type ambiente struct {
	t     *testing.T
	srv   *httptest.Server
	app   *Server
	store *fakeStore
	fila  *fakeFila
	dir   string
}

func novoAmbiente(t *testing.T) *ambiente {
	t.Helper()
	a := &ambiente{t: t, store: novoFakeStore(), fila: &fakeFila{}, dir: t.TempDir()}
	s := &Server{
		Store:         a.store,
		Fila:          a.fila,
		Auth:          Auth{Segredo: []byte("segredo-de-teste-123"), Validade: time.Hour},
		DataDir:       a.dir,
		MaxUploadByte: 10 << 20,
	}
	a.app = s
	a.srv = httptest.NewServer(s.Routes())
	t.Cleanup(a.srv.Close)
	return a
}

func (a *ambiente) req(metodo, rota, token string, corpo io.Reader, contentType string) *http.Response {
	a.t.Helper()
	r, _ := http.NewRequest(metodo, a.srv.URL+rota, corpo)
	if token != "" {
		r.Header.Set("Authorization", "Bearer "+token)
	}
	if contentType != "" {
		r.Header.Set("Content-Type", contentType)
	}
	resp, err := http.DefaultClient.Do(r)
	if err != nil {
		a.t.Fatal(err)
	}
	a.t.Cleanup(func() { resp.Body.Close() })
	return resp
}

func (a *ambiente) json(metodo, rota, token, corpo string) *http.Response {
	return a.req(metodo, rota, token, strings.NewReader(corpo), "application/json")
}

func (a *ambiente) usuario(email string) string {
	a.t.Helper()
	cred := fmt.Sprintf(`{"email":%q,"senha":"senha-forte"}`, email)
	esperar(a.t, a.json("POST", "/usuarios", "", cred), http.StatusCreated)
	resp := a.json("POST", "/login", "", cred)
	esperar(a.t, resp, http.StatusOK)
	var out map[string]string
	json.NewDecoder(resp.Body).Decode(&out)
	return out["token"]
}

func (a *ambiente) upload(token string, nomes ...string) *http.Response {
	a.t.Helper()
	var buf bytes.Buffer
	mw := multipart.NewWriter(&buf)
	for _, n := range nomes {
		w, _ := mw.CreateFormFile("video", n)
		w.Write([]byte("conteudo de " + n))
	}
	mw.Close()
	return a.req("POST", "/videos", token, &buf, mw.FormDataContentType())
}

func esperar(t *testing.T, resp *http.Response, status int) {
	t.Helper()
	if resp.StatusCode != status {
		corpo, _ := io.ReadAll(resp.Body)
		t.Fatalf("%s %s: status %d, esperado %d (%s)", resp.Request.Method, resp.Request.URL.Path, resp.StatusCode, status, corpo)
	}
}

// ---- testes ----

func TestCadastroELogin(t *testing.T) {
	a := novoAmbiente(t)
	if a.usuario("Ana@Exemplo.com") == "" {
		t.Fatal("login não devolveu token")
	}
	esperar(t, a.json("POST", "/usuarios", "", `{"email":"ana@exemplo.com","senha":"outra-senha"}`), http.StatusConflict)
	esperar(t, a.json("POST", "/login", "", `{"email":"ana@exemplo.com","senha":"errada123"}`), http.StatusUnauthorized)
	esperar(t, a.json("POST", "/login", "", `{"email":"ninguem@exemplo.com","senha":"senha-forte"}`), http.StatusUnauthorized)
	esperar(t, a.json("POST", "/login", "", `nao e json`), http.StatusBadRequest)
}

func TestCadastroValidaEntrada(t *testing.T) {
	a := novoAmbiente(t)
	for _, corpo := range []string{
		`{"email":"sem-arroba","senha":"senha-forte"}`,
		`{"email":"ok@exemplo.com","senha":"curta"}`,
		`{"email":"ok@exemplo.com","senha":"` + strings.Repeat("x", 73) + `"}`,
		`lixo`,
	} {
		esperar(t, a.json("POST", "/usuarios", "", corpo), http.StatusBadRequest)
	}
}

func TestRotasProtegidasExigemToken(t *testing.T) {
	a := novoAmbiente(t)
	esperar(t, a.req("GET", "/videos", "", nil, ""), http.StatusUnauthorized)
	esperar(t, a.req("GET", "/videos", "token-falso", nil, ""), http.StatusUnauthorized)

	vencido, _ := Auth{Segredo: []byte("segredo-de-teste-123"), Validade: -time.Minute}.GerarToken("u1")
	esperar(t, a.req("GET", "/videos", vencido, nil, ""), http.StatusUnauthorized)

	outroSegredo, _ := Auth{Segredo: []byte("outro-segredo-qualquer"), Validade: time.Hour}.GerarToken("u1")
	esperar(t, a.req("GET", "/videos", outroSegredo, nil, ""), http.StatusUnauthorized)
}

func TestUploadDeVariosVideosEnfileiraCadaUm(t *testing.T) {
	a := novoAmbiente(t)
	token := a.usuario("ana@exemplo.com")

	resp := a.upload(token, "ferias.mp4", "../../etc/passwd.MOV")
	esperar(t, resp, http.StatusAccepted)
	var aceitos []Video
	json.NewDecoder(resp.Body).Decode(&aceitos)

	if len(aceitos) != 2 || len(a.fila.msgs) != 2 {
		t.Fatalf("aceitos=%d mensagens=%d, esperado 2 e 2", len(aceitos), len(a.fila.msgs))
	}
	for i, m := range a.fila.msgs {
		if m.VideoID != aceitos[i].ID || aceitos[i].Status != queue.Pendente {
			t.Errorf("mensagem %d não bate com o vídeo aceito: %+v / %+v", i, m, aceitos[i])
		}
		if strings.Contains(m.Caminho, "..") || !strings.HasPrefix(m.Caminho, "uploads/") {
			t.Errorf("caminho inseguro: %s", m.Caminho)
		}
		if _, err := os.Stat(filepath.Join(a.dir, m.Caminho)); err != nil {
			t.Errorf("arquivo não foi salvo: %v", err)
		}
		if !a.store.pubs[m.VideoID] {
			t.Errorf("vídeo %s publicado mas não marcado, a outbox reenviaria", m.VideoID)
		}
	}
	if aceitos[1].NomeArquivo != "passwd.MOV" {
		t.Errorf("nome deveria perder o diretório, veio %q", aceitos[1].NomeArquivo)
	}
}

func TestUploadRecusaFormatoInvalidoSemEnfileirarNada(t *testing.T) {
	a := novoAmbiente(t)
	token := a.usuario("ana@exemplo.com")
	esperar(t, a.upload(token, "ok.mp4", "planilha.xlsx"), http.StatusBadRequest)
	esperar(t, a.upload(token), http.StatusBadRequest)
	esperar(t, a.req("POST", "/videos", token, strings.NewReader("x"), "text/plain"), http.StatusBadRequest)
	if len(a.fila.msgs) != 0 {
		t.Fatalf("nada deveria ir para a fila, foram %d", len(a.fila.msgs))
	}
}

// Pico com o RabbitMQ fora: o vídeo é aceito e a outbox entrega quando a fila volta.
func TestUploadComFilaForaAceitaEOutboxEntregaDepois(t *testing.T) {
	a := novoAmbiente(t)
	token := a.usuario("ana@exemplo.com")
	a.fila.err = errors.New("rabbit fora")

	esperar(t, a.upload(token, "video.mp4"), http.StatusAccepted)
	a.app.RepublicarPendentes(context.Background(), 0) // fila ainda fora: não perde nada
	if len(a.fila.msgs) != 0 || len(a.store.pubs) != 0 {
		t.Fatal("nada deveria constar como publicado com a fila fora")
	}

	a.fila.err = nil
	a.app.RepublicarPendentes(context.Background(), 0)
	if len(a.fila.msgs) != 1 || len(a.store.pubs) != 1 {
		t.Fatalf("outbox deveria publicar 1 vídeo, publicou %d", len(a.fila.msgs))
	}
	if v := a.store.videos[a.fila.msgs[0].VideoID]; v.Status != queue.Pendente {
		t.Fatalf("vídeo deveria seguir PENDENTE, ficou %s", v.Status)
	}

	a.app.RepublicarPendentes(context.Background(), 0) // já publicado: não reenvia
	if len(a.fila.msgs) != 1 {
		t.Fatalf("outbox reenviou vídeo já publicado: %d mensagens", len(a.fila.msgs))
	}
}

// A API caiu depois do INSERT e antes de gravar o arquivo: o vídeo vira ERRO em vez de ficar PENDENTE.
func TestOutboxMarcaErroQuandoArquivoNaoExiste(t *testing.T) {
	a := novoAmbiente(t)
	id, _ := a.store.CriarVideo(context.Background(), "u1", "sumiu.mp4")
	a.store.videos[id].CriadoEm = time.Now().Add(-time.Hour)

	a.app.RepublicarPendentes(context.Background(), time.Minute)
	if v := a.store.videos[id]; v.Status != queue.Erro || len(a.fila.msgs) != 0 {
		t.Fatalf("esperado ERRO sem publicar, veio %s com %d mensagens", v.Status, len(a.fila.msgs))
	}
}

func TestListagemEDownloadSoDoDono(t *testing.T) {
	a := novoAmbiente(t)
	ana := a.usuario("ana@exemplo.com")
	bia := a.usuario("bia@exemplo.com")
	esperar(t, a.upload(ana, "ana.mp4"), http.StatusAccepted)
	id := a.fila.msgs[0].VideoID

	// Ainda pendente: download não disponível.
	esperar(t, a.req("GET", "/videos/"+id+"/download", ana, nil, ""), http.StatusConflict)

	// Worker conclui.
	os.MkdirAll(filepath.Join(a.dir, "outputs"), 0o755)
	os.WriteFile(filepath.Join(a.dir, "outputs", id+".zip"), []byte("PK-zip"), 0o644)
	if err := TratarResultado(context.Background(), a.store, nil, queue.ResultadoVideo{VideoID: id, Status: queue.Concluido, ZipPath: "outputs/" + id + ".zip", Frames: 3}); err != nil {
		t.Fatal(err)
	}

	resp := a.req("GET", "/videos", ana, nil, "")
	esperar(t, resp, http.StatusOK)
	var lista []Video
	json.NewDecoder(resp.Body).Decode(&lista)
	if len(lista) != 1 || lista[0].Status != queue.Concluido || lista[0].DownloadURL == "" {
		t.Fatalf("listagem inesperada: %+v", lista)
	}

	resp = a.req("GET", lista[0].DownloadURL, ana, nil, "")
	esperar(t, resp, http.StatusOK)
	corpo, _ := io.ReadAll(resp.Body)
	if string(corpo) != "PK-zip" || !strings.Contains(resp.Header.Get("Content-Disposition"), "ana_frames.zip") {
		t.Fatalf("download inesperado: %q %q", corpo, resp.Header.Get("Content-Disposition"))
	}

	// Outro usuário não vê nem baixa.
	resp = a.req("GET", "/videos", bia, nil, "")
	json.NewDecoder(resp.Body).Decode(&lista)
	if len(lista) != 0 {
		t.Fatalf("bia não deveria ver vídeos da ana: %+v", lista)
	}
	esperar(t, a.req("GET", "/videos/"+id+"/download", bia, nil, ""), http.StatusNotFound)
}

func TestErroNotificaDonoPorEmail(t *testing.T) {
	a := novoAmbiente(t)
	a.usuario("ana@exemplo.com")
	id, _ := a.store.CriarVideo(context.Background(), a.store.usuarios["ana@exemplo.com"].ID, "quebrado.mp4")

	var para, assunto string
	notificar := func(p, s, _ string) error { para, assunto = p, s; return nil }

	r := queue.ResultadoVideo{VideoID: id, Status: queue.Erro, Erro: "ffmpeg: arquivo inválido"}
	if err := TratarResultado(context.Background(), a.store, notificar, r); err != nil {
		t.Fatal(err)
	}
	if para != "ana@exemplo.com" || !strings.Contains(assunto, "quebrado.mp4") {
		t.Fatalf("e-mail errado: para=%q assunto=%q", para, assunto)
	}

	// Reentrega da mesma mensagem: ignorada, sem segundo e-mail.
	para = ""
	if err := TratarResultado(context.Background(), a.store, notificar, r); err != nil || para != "" {
		t.Fatalf("mensagem repetida deveria ser ignorada: err=%v para=%q", err, para)
	}
}

func TestConclusaoNaoNotifica(t *testing.T) {
	a := novoAmbiente(t)
	id, _ := a.store.CriarVideo(context.Background(), "u1", "ok.mp4")
	notificar := func(_, _, _ string) error { t.Fatal("não deveria enviar e-mail"); return nil }
	if err := TratarResultado(context.Background(), a.store, notificar, queue.ResultadoVideo{VideoID: id, Status: queue.Processando}); err != nil {
		t.Fatal(err)
	}
	if err := TratarResultado(context.Background(), a.store, notificar, queue.ResultadoVideo{VideoID: id, Status: queue.Concluido, ZipPath: "outputs/x.zip"}); err != nil {
		t.Fatal(err)
	}
}

func TestPaginaEHealth(t *testing.T) {
	a := novoAmbiente(t)
	esperar(t, a.req("GET", "/", "", nil, ""), http.StatusOK)
	esperar(t, a.req("GET", "/health", "", nil, ""), http.StatusOK)
	esperar(t, a.req("GET", "/metrics", "", nil, ""), http.StatusOK)
}

type fakeAck struct{ acks, descartes, devolvidos int }

func (f *fakeAck) Ack(uint64, bool) error { f.acks++; return nil }
func (f *fakeAck) Nack(_ uint64, _ bool, requeue bool) error {
	if requeue {
		f.devolvidos++
	} else {
		f.descartes++
	}
	return nil
}
func (f *fakeAck) Reject(uint64, bool) error { return nil }

func TestConsumirResultadosConfirmaValidasEDescartaInvalidas(t *testing.T) {
	store := novoFakeStore()
	id, _ := store.CriarVideo(context.Background(), "u1", "ok.mp4")
	ack := &fakeAck{}
	entregas := make(chan amqp.Delivery, 2)
	entregas <- amqp.Delivery{Acknowledger: ack, Body: []byte(`{"video_id":"` + id + `","status":"PROCESSANDO"}`)}
	entregas <- amqp.Delivery{Acknowledger: ack, Body: []byte(`isso não é json`)}
	close(entregas)

	ConsumirResultados(context.Background(), entregas, store, nil)

	if ack.acks != 1 || ack.descartes != 1 || ack.devolvidos != 0 {
		t.Fatalf("acks=%d descartes=%d devolvidos=%d", ack.acks, ack.descartes, ack.devolvidos)
	}
	if store.videos[id].Status != queue.Processando {
		t.Fatalf("status não foi gravado: %s", store.videos[id].Status)
	}
}
