// Package queue define o contrato das mensagens entre API e worker e um
// cliente mínimo de RabbitMQ com garantia de entrega (fila durável,
// mensagem persistente, publisher confirm e ack manual).
package queue

import (
	"context"
	"encoding/json"
	"errors"
	"sync"

	amqp "github.com/rabbitmq/amqp091-go"
)

const (
	// FilaProcessar recebe os vídeos que a API aceitou (API -> worker).
	FilaProcessar = "videos.processar"
	// FilaResultado recebe as mudanças de status (worker -> API).
	FilaResultado = "videos.resultado"
)

type Status string

const (
	Pendente    Status = "PENDENTE"
	Processando Status = "PROCESSANDO"
	Concluido   Status = "CONCLUIDO"
	Erro        Status = "ERRO"
)

// ProcessarVideo é o comando que a API publica para o worker.
// Caminho é relativo ao volume compartilhado (DATA_DIR).
type ProcessarVideo struct {
	VideoID string `json:"video_id"`
	Caminho string `json:"caminho"`
}

// ResultadoVideo é o evento que o worker publica a cada mudança de status.
type ResultadoVideo struct {
	VideoID string `json:"video_id"`
	Status  Status `json:"status"`
	ZipPath string `json:"zip_path,omitempty"`
	Frames  int    `json:"frames,omitempty"`
	Erro    string `json:"erro,omitempty"`
}

type Conn struct {
	conn *amqp.Connection
	mu   sync.Mutex // um canal de publicação compartilhado entre goroutines
	pub  *amqp.Channel
}

// Dial conecta, declara as filas (idempotente) e liga o modo confirm no canal de publicação.
func Dial(url string) (*Conn, error) {
	conn, err := amqp.Dial(url)
	if err != nil {
		return nil, err
	}
	ch, err := conn.Channel()
	if err == nil {
		err = declarar(ch)
	}
	if err == nil {
		err = ch.Confirm(false)
	}
	if err != nil {
		conn.Close()
		return nil, err
	}
	return &Conn{conn: conn, pub: ch}, nil
}

func declarar(ch *amqp.Channel) error {
	for _, fila := range []string{FilaProcessar, FilaResultado} {
		// durable=true: a fila sobrevive a um restart do broker.
		if _, err := ch.QueueDeclare(fila, true, false, false, false, nil); err != nil {
			return err
		}
	}
	return nil
}

// Publish só devolve nil depois que o broker confirmou que gravou a mensagem.
func (c *Conn) Publish(ctx context.Context, fila string, v any) error {
	body, err := json.Marshal(v)
	if err != nil {
		return err
	}
	c.mu.Lock()
	confirmacao, err := c.pub.PublishWithDeferredConfirmWithContext(ctx, "", fila, false, false, amqp.Publishing{
		ContentType:  "application/json",
		DeliveryMode: amqp.Persistent,
		Body:         body,
	})
	c.mu.Unlock()
	if err != nil {
		return err
	}
	ok, err := confirmacao.WaitContext(ctx)
	if err != nil {
		return err
	}
	if !ok {
		return errors.New("rabbitmq recusou a mensagem")
	}
	return nil
}

// Consume abre um canal próprio. prefetch limita quantas mensagens sem ack
// ficam com este consumidor ao mesmo tempo; o resto espera na fila.
func (c *Conn) Consume(fila string, prefetch int) (<-chan amqp.Delivery, error) {
	ch, err := c.conn.Channel()
	if err != nil {
		return nil, err
	}
	if err := ch.Qos(prefetch, 0, false); err != nil {
		return nil, err
	}
	return ch.Consume(fila, "", false, false, false, false, nil)
}

func (c *Conn) Close() error { return c.conn.Close() }
