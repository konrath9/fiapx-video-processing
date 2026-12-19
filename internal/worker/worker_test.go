package worker

import (
	"archive/zip"
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"fiapx/internal/queue"
)

// testdata/amostra.mp4: 3 s, 10 fps, gerado com
// ffmpeg -f lavfi -i testsrc=duration=3:size=160x120:rate=10 -pix_fmt yuv420p amostra.mp4
const amostra = "../../testdata/amostra.mp4"

func exigirFFmpeg(t *testing.T) {
	t.Helper()
	if _, err := exec.LookPath("ffmpeg"); err != nil {
		t.Skip("ffmpeg não está no PATH")
	}
}

type fakeFila struct{ msgs []queue.ResultadoVideo }

func (f *fakeFila) Publish(_ context.Context, _ string, v any) error {
	f.msgs = append(f.msgs, v.(queue.ResultadoVideo))
	return nil
}

func copiar(t *testing.T, de, para string) {
	t.Helper()
	b, err := os.ReadFile(de)
	if err != nil {
		t.Fatal(err)
	}
	os.MkdirAll(filepath.Dir(para), 0o755)
	if err := os.WriteFile(para, b, 0o644); err != nil {
		t.Fatal(err)
	}
}

func TestExtrairFramesGeraZipComUmFramePorSegundo(t *testing.T) {
	exigirFFmpeg(t)
	destino := filepath.Join(t.TempDir(), "out", "frames.zip")

	n, err := ExtrairFrames(context.Background(), amostra, destino)
	if err != nil {
		t.Fatal(err)
	}
	if n != 3 {
		t.Fatalf("esperado 3 frames, veio %d", n)
	}
	zr, err := zip.OpenReader(destino)
	if err != nil {
		t.Fatal(err)
	}
	defer zr.Close()
	if len(zr.File) != 3 || zr.File[0].Name != "frame_0001.png" {
		t.Fatalf("conteúdo do zip inesperado: %d arquivos, primeiro %q", len(zr.File), zr.File[0].Name)
	}
	if _, err := os.Stat(destino + ".tmp"); !os.IsNotExist(err) {
		t.Fatal("arquivo .tmp ficou para trás")
	}
}

func TestProcessarSucessoPublicaProcessandoEConcluido(t *testing.T) {
	exigirFFmpeg(t)
	dir := t.TempDir()
	copiar(t, amostra, filepath.Join(dir, "uploads", "v1.mp4"))
	fila := &fakeFila{}

	if err := Processar(context.Background(), fila, dir, queue.ProcessarVideo{VideoID: "v1", Caminho: "uploads/v1.mp4"}); err != nil {
		t.Fatal(err)
	}
	if len(fila.msgs) != 2 || fila.msgs[0].Status != queue.Processando || fila.msgs[1].Status != queue.Concluido {
		t.Fatalf("sequência de status inesperada: %+v", fila.msgs)
	}
	if fila.msgs[1].Frames != 3 || fila.msgs[1].ZipPath != "outputs/v1.zip" {
		t.Fatalf("resultado inesperado: %+v", fila.msgs[1])
	}
	if _, err := os.Stat(filepath.Join(dir, "outputs", "v1.zip")); err != nil {
		t.Fatal("zip não foi gerado")
	}
	if _, err := os.Stat(filepath.Join(dir, "uploads", "v1.mp4")); !os.IsNotExist(err) {
		t.Fatal("vídeo original deveria ser apagado após o sucesso")
	}
}

func TestProcessarArquivoInvalidoPublicaErro(t *testing.T) {
	dir := t.TempDir()
	os.MkdirAll(filepath.Join(dir, "uploads"), 0o755)
	os.WriteFile(filepath.Join(dir, "uploads", "v2.mp4"), []byte("isto não é um vídeo"), 0o644)
	fila := &fakeFila{}

	if err := Processar(context.Background(), fila, dir, queue.ProcessarVideo{VideoID: "v2", Caminho: "uploads/v2.mp4"}); err != nil {
		t.Fatal(err)
	}
	final := fila.msgs[len(fila.msgs)-1]
	if final.Status != queue.Erro || final.Erro == "" {
		t.Fatalf("esperado ERRO com motivo, veio %+v", final)
	}
	if _, err := os.Stat(filepath.Join(dir, "uploads", "v2.mp4")); err != nil {
		t.Fatal("vídeo com erro deve ficar para análise")
	}
}

func TestProcessarCanceladoNaoMarcaErro(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	fila := &fakeFila{}
	// Contexto já cancelado: Publish do fake não olha o ctx, então PROCESSANDO sai,
	// mas o resultado final não pode ser ERRO: a mensagem tem que voltar para a fila.
	if err := Processar(ctx, fila, t.TempDir(), queue.ProcessarVideo{VideoID: "v3", Caminho: "uploads/v3.mp4"}); err == nil {
		t.Fatal("esperado erro para a mensagem voltar à fila")
	}
	for _, m := range fila.msgs {
		if m.Status == queue.Erro {
			t.Fatal("desligamento não pode virar ERRO")
		}
	}
}
