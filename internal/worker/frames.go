package worker

import (
	"archive/zip"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
)

// ExtrairFrames tira 1 frame por segundo do vídeo e grava todos num zip em destinoZip.
// Devolve quantos frames foram extraídos.
func ExtrairFrames(ctx context.Context, video, destinoZip string) (int, error) {
	tmp, err := os.MkdirTemp("", "frames-*")
	if err != nil {
		return 0, err
	}
	defer os.RemoveAll(tmp)

	cmd := exec.CommandContext(ctx, "ffmpeg",
		"-hide_banner", "-loglevel", "error",
		"-i", video,
		"-vf", "fps=1",
		"-y", filepath.Join(tmp, "frame_%04d.png"),
	)
	if saida, err := cmd.CombinedOutput(); err != nil {
		return 0, fmt.Errorf("ffmpeg: %w: %s", err, ultimos(saida, 300))
	}

	frames, err := filepath.Glob(filepath.Join(tmp, "*.png"))
	if err != nil {
		return 0, err
	}
	if len(frames) == 0 {
		return 0, errors.New("nenhum frame extraído do vídeo")
	}

	if err := os.MkdirAll(filepath.Dir(destinoZip), 0o755); err != nil {
		return 0, err
	}
	// Grava num .tmp e renomeia: quem ler o destino nunca vê um zip pela metade.
	if err := criarZip(frames, destinoZip+".tmp"); err != nil {
		os.Remove(destinoZip + ".tmp")
		return 0, err
	}
	return len(frames), os.Rename(destinoZip+".tmp", destinoZip)
}

func criarZip(arquivos []string, destino string) error {
	f, err := os.Create(destino)
	if err != nil {
		return err
	}
	defer f.Close()

	zw := zip.NewWriter(f)
	for _, arq := range arquivos {
		if err := adicionar(zw, arq); err != nil {
			return err
		}
	}
	// Close grava o diretório central do zip; sem checar o erro dá para gerar zip corrompido.
	if err := zw.Close(); err != nil {
		return err
	}
	return f.Close()
}

func adicionar(zw *zip.Writer, caminho string) error {
	src, err := os.Open(caminho)
	if err != nil {
		return err
	}
	defer src.Close()
	dst, err := zw.Create(filepath.Base(caminho))
	if err != nil {
		return err
	}
	_, err = io.Copy(dst, src)
	return err
}

func ultimos(b []byte, n int) string {
	if len(b) > n {
		b = b[len(b)-n:]
	}
	return string(b)
}
