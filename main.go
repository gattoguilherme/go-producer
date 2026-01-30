package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"os"
	"time"
	"unicode"

	"github.com/IBM/sarama"
)

var kafkaAddress = os.Getenv("KAFKA_ADDRESS")
var producer sarama.SyncProducer

type Order struct {
	CustomerName string `json:"customer_name"`
	CoffeeType   string `json:"coffee_type"`
}

func main() {
	buildKafkaConnection()
	defer producer.Close()

	http.HandleFunc("/order", placeOrder)
	log.Println("Listening on port 3000 :)")
	log.Fatal(http.ListenAndServe(":3000", nil))
}

func buildKafkaConnection() {
	brokers := []string{"localhost:9092"}
	if kafkaAddress != "" {
		brokers = []string{kafkaAddress}
	}

	var err error
	for i := 0; i < 20; i++ {
		producer, err = ConnectProducer(brokers)
		if err == nil {
			fmt.Printf("Kafka Connected\n")
			break
		}
		log.Printf("Kafka not ready: %v. Retrying in 3 seconds...\n", err)
		time.Sleep(3 * time.Second)
	}
	if err != nil {
		panic(err)
	}
}

func ConnectProducer(brokers []string) (sarama.SyncProducer, error) {
	config := sarama.NewConfig()
	config.Producer.Return.Successes = true
	config.Producer.RequiredAcks = sarama.WaitForAll
	config.Producer.Retry.Max = 5

	return sarama.NewSyncProducer(brokers, config)
}

func PushOrderToQueue(topic string, message []byte) error {
	// New Kafka message
	msg := &sarama.ProducerMessage{
		Topic: topic,
		Value: sarama.StringEncoder(message),
	}

	partition, offset, err := producer.SendMessage(msg)
	if err != nil {
		return err
	}

	log.Printf("Order is stored in topic(%s)/partition(%d)/offset(%d)\n",
		topic,
		partition,
		offset)

	return nil
}

func placeOrder(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Invalid request method", http.StatusMethodNotAllowed)
	}

	// 1. Parse request body into order
	order := new(Order)

	if err := json.NewDecoder(r.Body).Decode(order); err != nil {
		log.Println(err)
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	if err := validadeKey(order.CustomerName); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	// 2. Convert body into bytes
	orderInBytes, err := json.Marshal(order)
	if err != nil {
		log.Println(err)
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	// 3. Send the bytes to kafka
	err = PushOrderToQueue("coffee_orders", orderInBytes)
	if err != nil {
		log.Println(err)
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	// 4. Respond back to the user
	response := map[string]interface{}{
		"success": true,
		"msg":     "Order for " + order.CustomerName + " placed successfully!",
	}

	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(response); err != nil {
		log.Println(err)
		http.Error(w, "Error placing order", http.StatusInternalServerError)
		return
	}
}

func validadeKey(key string) error {
	for _, r := range key {
		if !unicode.IsLetter(r) && !unicode.IsDigit(r) {
			return errors.New("key contains space or special characters")
		}
	}
	return nil
}
