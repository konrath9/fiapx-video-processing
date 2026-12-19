package api

import (
	"context"
	"errors"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"time"

	"fiapx/internal/queue"
)

// A outbox é a própria tabela videos: publicado_em nulo quer dizer "aceito, mas a fila
// ainda não confirmou". Cobre a API cair, ou o RabbitMQ estar fora, entre o INSERT e o publish.
// Publicar de novo é seguro: o worker gera o mesmo zip e o status final nunca é sobrescrito.

func (s *Server) publicar(ctx context.Context, id, caminho string) error {
	if err := s.Fila.Publish(ctx, queue.FilaProcessar, queue.ProcessarVideo{VideoID: id, Caminho: caminho}); err != nil {
		return err
	}
	return s.Store.MarcarPublicado(ctx, id)
}

// RepublicarPendentes reenvia à fila os vídeos esquecidos há mais de idadeMinima.
// ponytail: idadeMinima precisa passar do tempo de gravar um upload no disco, senão um vídeo
// ainda sendo salvo seria publicado pela metade; marcar "upload completo" no banco se isso apertar.
func (s *Server) RepublicarPendentes(ctx context.Context, idadeMinima time.Duration) {
	videos, err := s.Store.NaoPublicados(ctx, time.Now().Add(-idadeMinima))
	if err != nil {
		slog.Error("outbox: falha ao buscar pendentes", "erro", err)
		return
	}
	for _, v := range videos {
		caminho := caminhoUpload(v.ID, v.NomeArquivo)
		if _, err := os.Stat(filepath.Join(s.DataDir, caminho)); errors.Is(err, fs.ErrNotExist) {
			// A API caiu antes de gravar o arquivo: não há o que processar.
			s.marcarErro(ctx, v.ID, errors.New("upload interrompido, envie o vídeo de novo"))
			continue
		}
		if err := s.publicar(ctx, v.ID, caminho); err != nil {
			slog.Error("outbox: fila indisponível, tenta no próximo ciclo", "erro", err)
			return
		}
		slog.Info("outbox: vídeo republicado", "video_id", v.ID)
	}
}
