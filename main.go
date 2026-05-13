package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"sync"
	"time"
)

type KVStore struct {
	data     map[string]string
	expireAt map[string]time.Time
	mu       sync.RWMutex
}

type TransactionEntry struct {
	value    string
	expireAt time.Time
	isDelete bool
}

type Transaction struct {
	data     map[string]TransactionEntry
	mu       sync.Mutex
}

var store *KVStore
var transactions map[string]*Transaction
var txMu sync.RWMutex
var txCounter int64

func main() {
	port := flag.String("port", "8080", "HTTP server port")
	dataFile := flag.String("data", "./data.json", "Data file path for persistence")
	flag.Parse()

	store = &KVStore{
		data:     make(map[string]string),
		expireAt: make(map[string]time.Time),
	}

	transactions = make(map[string]*Transaction)

	if err := store.loadFromFile(*dataFile); err != nil {
		log.Printf("Warning: failed to load data: %v", err)
	}

	go store.startPersistence(*dataFile)

	http.HandleFunc("/set", handleSet)
	http.HandleFunc("/get", handleGet)
	http.HandleFunc("/delete", handleDelete)
	http.HandleFunc("/exists", handleExists)
	http.HandleFunc("/ttl", handleTTL)
	http.HandleFunc("/keys", handleKeys)
	http.HandleFunc("/begin", handleBegin)
	http.HandleFunc("/commit", handleCommit)
	http.HandleFunc("/rollback", handleRollback)
	http.HandleFunc("/stats", handleStats)

	log.Printf("Server starting on port %s", *port)
	log.Fatal(http.ListenAndServe(":"+*port, nil))
}

func (s *KVStore) loadFromFile(filename string) error {
	file, err := os.Open(filename)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	defer file.Close()

	var data struct {
		Data     map[string]string    `json:"data"`
		ExpireAt map[string]time.Time `json:"expire_at"`
	}
	decoder := json.NewDecoder(file)
	if err := decoder.Decode(&data); err != nil {
		return err
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	s.data = data.Data
	s.expireAt = data.ExpireAt
	return nil
}

func (s *KVStore) startPersistence(filename string) {
	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()

	for range ticker.C {
		s.mu.RLock()
		dataCopy := make(map[string]string)
		expireCopy := make(map[string]time.Time)
		for k, v := range s.data {
			dataCopy[k] = v
		}
		for k, v := range s.expireAt {
			expireCopy[k] = v
		}
		s.mu.RUnlock()

		data := struct {
			Data     map[string]string    `json:"data"`
			ExpireAt map[string]time.Time `json:"expire_at"`
		}{
			Data:     dataCopy,
			ExpireAt: expireCopy,
		}

		file, err := os.Create(filename)
		if err != nil {
			log.Printf("Persistence error: %v", err)
			continue
		}
		encoder := json.NewEncoder(file)
		if err := encoder.Encode(data); err != nil {
			log.Printf("Persistence error: %v", err)
		}
		file.Close()
	}
}

func handleSet(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	key := r.URL.Query().Get("key")
	value := r.URL.Query().Get("value")
	ttlStr := r.URL.Query().Get("ttl")
	txID := r.URL.Query().Get("transaction_id")

	if key == "" || value == "" {
		http.Error(w, "Key and value required", http.StatusBadRequest)
		return
	}

	var ttl int
	if ttlStr != "" {
		if _, err := fmt.Sscanf(ttlStr, "%d", &ttl); err != nil {
			http.Error(w, "Invalid TTL", http.StatusBadRequest)
			return
		}
	}

	if txID != "" {
		txMu.RLock()
		tx, ok := transactions[txID]
		txMu.RUnlock()

		if !ok {
			http.Error(w, "Invalid transaction ID", http.StatusBadRequest)
			return
		}

		tx.mu.Lock()
		var expireAt time.Time
		if ttl > 0 {
			expireAt = time.Now().Add(time.Duration(ttl) * time.Second)
		}
		tx.data[key] = TransactionEntry{
			value:    value,
			expireAt: expireAt,
			isDelete: false,
		}
		tx.mu.Unlock()

		w.WriteHeader(http.StatusOK)
		fmt.Fprintf(w, "OK")
		return
	}

	store.mu.Lock()
	defer store.mu.Unlock()
	store.data[key] = value
	if ttl > 0 {
		store.expireAt[key] = time.Now().Add(time.Duration(ttl) * time.Second)
	} else {
		delete(store.expireAt, key)
	}
	w.WriteHeader(http.StatusOK)
	fmt.Fprintf(w, "OK")
}

func handleGet(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	key := r.URL.Query().Get("key")
	if key == "" {
		http.Error(w, "Key required", http.StatusBadRequest)
		return
	}

	store.mu.RLock()
	defer store.mu.RUnlock()

	if expireTime, ok := store.expireAt[key]; ok && time.Now().After(expireTime) {
		delete(store.data, key)
		delete(store.expireAt, key)
		http.Error(w, "Key not found", http.StatusNotFound)
		return
	}

	value, ok := store.data[key]
	if !ok {
		http.Error(w, "Key not found", http.StatusNotFound)
		return
	}
	fmt.Fprint(w, value)
}

func handleDelete(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodDelete {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	key := r.URL.Query().Get("key")
	txID := r.URL.Query().Get("transaction_id")

	if key == "" {
		http.Error(w, "Key required", http.StatusBadRequest)
		return
	}

	if txID != "" {
		txMu.RLock()
		tx, ok := transactions[txID]
		txMu.RUnlock()

		if !ok {
			http.Error(w, "Invalid transaction ID", http.StatusBadRequest)
			return
		}

		tx.mu.Lock()
		tx.data[key] = TransactionEntry{
			isDelete: true,
		}
		tx.mu.Unlock()

		w.WriteHeader(http.StatusOK)
		fmt.Fprintf(w, "OK")
		return
	}

	store.mu.Lock()
	defer store.mu.Unlock()
	delete(store.data, key)
	delete(store.expireAt, key)
	w.WriteHeader(http.StatusOK)
	fmt.Fprintf(w, "OK")
}

func handleExists(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	key := r.URL.Query().Get("key")
	if key == "" {
		http.Error(w, "Key required", http.StatusBadRequest)
		return
	}

	store.mu.RLock()
	defer store.mu.RUnlock()

	if expireTime, ok := store.expireAt[key]; ok && time.Now().After(expireTime) {
		delete(store.data, key)
		delete(store.expireAt, key)
		fmt.Fprintf(w, "false")
		return
	}

	_, ok := store.data[key]
	fmt.Fprintf(w, "%t", ok)
}

func handleTTL(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	key := r.URL.Query().Get("key")
	if key == "" {
		http.Error(w, "Key required", http.StatusBadRequest)
		return
	}

	store.mu.RLock()
	defer store.mu.RUnlock()

	expireTime, ok := store.expireAt[key]
	if !ok {
		fmt.Fprintf(w, "-1")
		return
	}

	if time.Now().After(expireTime) {
		delete(store.data, key)
		delete(store.expireAt, key)
		fmt.Fprintf(w, "-2")
		return
	}

	ttl := int(time.Until(expireTime).Seconds())
	fmt.Fprintf(w, "%d", ttl)
}

func handleKeys(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	prefix := r.URL.Query().Get("prefix")

	store.mu.RLock()
	defer store.mu.RUnlock()

	keys := make([]string, 0)
	now := time.Now()
	for k := range store.data {
		if expireTime, ok := store.expireAt[k]; ok && now.After(expireTime) {
			continue
		}
		if prefix == "" || len(k) >= len(prefix) && k[:len(prefix)] == prefix {
			keys = append(keys, k)
		}
	}

	json.NewEncoder(w).Encode(keys)
}

func handleBegin(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	txMu.Lock()
	txCounter++
	txID := fmt.Sprintf("tx_%d_%d", time.Now().UnixNano(), txCounter)
	tx := &Transaction{
		data: make(map[string]TransactionEntry),
	}
	transactions[txID] = tx
	txMu.Unlock()

	w.WriteHeader(http.StatusOK)
	fmt.Fprint(w, txID)
}

func handleCommit(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	txID := r.URL.Query().Get("transaction_id")
	if txID == "" {
		http.Error(w, "Transaction ID required", http.StatusBadRequest)
		return
	}

	txMu.Lock()
	tx, ok := transactions[txID]
	if !ok {
		txMu.Unlock()
		http.Error(w, "Invalid transaction ID", http.StatusBadRequest)
		return
	}
	delete(transactions, txID)
	txMu.Unlock()

	tx.mu.Lock()
	store.mu.Lock()
	for k, entry := range tx.data {
		if entry.isDelete {
			delete(store.data, k)
			delete(store.expireAt, k)
		} else {
			store.data[k] = entry.value
			if !entry.expireAt.IsZero() {
				store.expireAt[k] = entry.expireAt
			} else {
				delete(store.expireAt, k)
			}
		}
	}
	store.mu.Unlock()
	tx.mu.Unlock()

	w.WriteHeader(http.StatusOK)
	fmt.Fprintf(w, "OK")
}

func handleRollback(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	txID := r.URL.Query().Get("transaction_id")
	if txID == "" {
		http.Error(w, "Transaction ID required", http.StatusBadRequest)
		return
	}

	txMu.Lock()
	_, ok := transactions[txID]
	if !ok {
		txMu.Unlock()
		http.Error(w, "Invalid transaction ID", http.StatusBadRequest)
		return
	}
	delete(transactions, txID)
	txMu.Unlock()

	w.WriteHeader(http.StatusOK)
	fmt.Fprintf(w, "OK")
}

func handleStats(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	store.mu.RLock()
	defer store.mu.RUnlock()

	keyCount := len(store.data)
	memUsage := 0
	for k, v := range store.data {
		memUsage += len(k) + len(v)
	}

	stats := struct {
		KeyCount int `json:"key_count"`
		MemUsage int `json:"mem_usage_bytes"`
	}{
		KeyCount: keyCount,
		MemUsage: memUsage,
	}

	json.NewEncoder(w).Encode(stats)
}
