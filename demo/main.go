
package main

import (
	"fmt"
	"broker/sdk"
)

func main() {
	client := sdk.NewClient("http://localhost:8080")
	topic := "events"

	fmt.Println("Отправляем сообщения...")
	for i := 1; i <= 5; i++ {
		client.Publish(topic, fmt.Sprintf("Message payload %d", i))
	}

	fmt.Println("\n--- Кейс: Load Balancing (одна группа, два подписчика) ---")
	// Подписчик 1 и Подписчик 2 читают по очереди, сообщения распределяются между ними
	for i := 0; i < 5; i++ {
		if i%2 == 0 {
			id, msg, _ := client.Consume(topic, "GroupA")
			client.Ack(topic, "GroupA", id)
			fmt.Printf("Подписчик 1 (GroupA) обработал: %s\n", msg)
		} else {
			id, msg, _ := client.Consume(topic, "GroupA")
			client.Ack(topic, "GroupA", id)
			fmt.Printf("Подписчик 2 (GroupA) обработал: %s\n", msg)
		}
	}

	fmt.Println("\n--- Кейс: Multiple Groups (независимое чтение) ---")
	// Группа B читает те же самые сообщения с самого начала независимо от Группы A
	for i := 0; i < 5; i++ {
		id, msg, _ := client.Consume(topic, "GroupB")
		client.Ack(topic, "GroupB", id)
		fmt.Printf("Подписчик (GroupB) обработал: %s\n", msg)
	}
}