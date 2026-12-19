package queue

import (
	"context"
	"encoding/json"
	"os"
	"testing"
	"time"
)

// Teste de integração: roda só com TEST_RABBITMQ_URL (o CI sobe um RabbitMQ para isso).
func TestPublicarEConsumir(t *testing.T) {
	url := os.Getenv("TEST_RABBITMQ_URL")
	if url == "" {
		t.Skip("TEST_RABBITMQ_URL não definida")
	}
	c, err := Dial(url)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// Fila própria do teste: as filas reais podem ter consumidores no ar (a API, por exemplo).
	const fila = "teste.publicar-consumir"
	if _, err := c.pub.QueueDeclare(fila, true, false, false, false, nil); err != nil {
		t.Fatal(err)
	}
	defer c.pub.QueueDelete(fila, false, false, false)

	enviado := ResultadoVideo{VideoID: "v1", Status: Concluido, Frames: 3}
	if err := c.Publish(ctx, fila, enviado); err != nil {
		t.Fatal(err)
	}

	entregas, err := c.Consume(fila, 1)
	if err != nil {
		t.Fatal(err)
	}
	select {
	case d := <-entregas:
		var recebido ResultadoVideo
		if err := json.Unmarshal(d.Body, &recebido); err != nil {
			t.Fatal(err)
		}
		if recebido != enviado {
			t.Fatalf("recebido %+v, enviado %+v", recebido, enviado)
		}
		if d.DeliveryMode != 2 {
			t.Fatal("mensagem deveria ser persistente")
		}
		d.Ack(false)
	case <-ctx.Done():
		t.Fatal("mensagem não chegou")
	}
}
