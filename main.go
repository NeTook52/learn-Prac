package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"os"
	"sync"
)

// Модели состояния (Менеджер Очередей)
type GroupState struct {
	Offset  int `json:"offset"`  // Последнее подтвержденное сообщение (ACK)
	Current int `json:"current"` // Указатель текущего чтения (Load Balancing)
}

// topic -> group -> state
type BrokerState map[string]map[string]*GroupState

var (
	mu    sync.Mutex
	state BrokerState = make(BrokerState)
)

const dataDir = "./data"

func main() {
	os.MkdirAll(dataDir, 0755)
	loadState()

	http.HandleFunc("/publish", handlePublish)
	http.HandleFunc("/consume", handleConsume)
	http.HandleFunc("/ack", handleAck)
	http.HandleFunc("/reset", handleReset)
	http.HandleFunc("/status", handleStatus)

	log.Println("Сервис-Брокер и Менеджер Очередей запущены на :8080")
	log.Fatal(http.ListenAndServe(":8080", nil))
}

func loadState() {
	b, err := os.ReadFile(dataDir + "/offsets.json")
	if err == nil {
		json.Unmarshal(b, &state)
	}
}

func saveState() {
	b, _ := json.MarshalIndent(state, "", "  ")
	os.WriteFile(dataDir+"/offsets.json", b, 0644)
}

// Сервис-Брокер: Запись в конец файла
func handlePublish(w http.ResponseWriter, r *http.Request) {
	topic := r.URL.Query().Get("topic")
	msg := r.URL.Query().Get("msg")

	mu.Lock()
	defer mu.Unlock()

	f, err := os.OpenFile(dataDir+"/"+topic+".log", os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0644)
	if err != nil {
		http.Error(w, err.Error(), 500)
		return
	}
	defer f.Close()

	f.WriteString(msg + "\n")
	f.Sync() // Гарантия Data Safety при kill -9
	w.WriteHeader(http.StatusOK)
}

// Сервис-Брокер + Менеджер Очередей: Чтение и балансировка
func handleConsume(w http.ResponseWriter, r *http.Request) {
	topic := r.URL.Query().Get("topic")
	group := r.URL.Query().Get("group")

	mu.Lock()
	defer mu.Unlock()

	if state[topic] == nil {
		state[topic] = make(map[string]*GroupState)
	}
	if state[topic][group] == nil {
		state[topic][group] = &GroupState{Offset: 0, Current: 0}
	}

	gs := state[topic][group]
	targetLine := gs.Current

	msg, err := readLine(dataDir+"/"+topic+".log", targetLine)
	if err != nil || msg == "" {
		http.Error(w, "No new messages", http.StatusNotFound)
		return
	}

	// Сдвигаем указатель чтения для балансировки нагрузки между клиентами одной группы
	gs.Current++
	saveState()

	w.Header().Set("X-Message-ID", fmt.Sprintf("%d", targetLine))
	w.Write([]byte(msg))
}

// Менеджер Очередей: Подтверждение
func handleAck(w http.ResponseWriter, r *http.Request) {
	topic := r.URL.Query().Get("topic")
	group := r.URL.Query().Get("group")
	idStr := r.URL.Query().Get("id")

	mu.Lock()
	defer mu.Unlock()

	var id int
	fmt.Sscanf(idStr, "%d", &id)

	if gs, ok := state[topic][group]; ok {
		if id >= gs.Offset {
			gs.Offset = id + 1
			saveState()
		}
	}
	w.WriteHeader(http.StatusOK)
}

// Восстановление после падения (Restart from Offset)
func handleReset(w http.ResponseWriter, r *http.Request) {
	topic := r.URL.Query().Get("topic")
	group := r.URL.Query().Get("group")

	mu.Lock()
	defer mu.Unlock()

	if gs, ok := state[topic][group]; ok {
		gs.Current = gs.Offset // Сбрасываем указатель чтения до последнего ACK
		saveState()
	}
	w.WriteHeader(http.StatusOK)
}

// Статус для мониторинга
func handleStatus(w http.ResponseWriter, r *http.Request) {
	mu.Lock()
	defer mu.Unlock()
	b, _ := json.MarshalIndent(state, "", "  ")
	w.Write(b)
}

// Вспомогательная функция чтения конкретной строки из лога
func readLine(filename string, lineNum int) (string, error) {
	f, err := os.Open(filename)
	if err != nil {
		return "", err
	}
	defer f.Close()

	scanner := bufio.NewScanner(f)
	current := 0
	for scanner.Scan() {
		if current == lineNum {
			return scanner.Text(), nil
		}
		current++
	}
	return "", fmt.Errorf("EOF")
}