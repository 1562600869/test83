package main

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"
	"time"
)

func setupTest() {
	store = &KVStore{
		data:     make(map[string]string),
		expireAt: make(map[string]time.Time),
	}
	transactions = make(map[string]*Transaction)
	txCounter = 0
}

func TestSetGet(t *testing.T) {
	setupTest()

	req := httptest.NewRequest("POST", "/set?key=test&value=hello", nil)
	w := httptest.NewRecorder()
	handleSet(w, req)

	if w.Code != http.StatusOK {
		t.Errorf("Expected status 200, got %d", w.Code)
	}

	req = httptest.NewRequest("GET", "/get?key=test", nil)
	w = httptest.NewRecorder()
	handleGet(w, req)

	if w.Code != http.StatusOK {
		t.Errorf("Expected status 200, got %d", w.Code)
	}

	if w.Body.String() != "hello" {
		t.Errorf("Expected 'hello', got '%s'", w.Body.String())
	}
}

func TestGetNotFound(t *testing.T) {
	setupTest()

	req := httptest.NewRequest("GET", "/get?key=nonexistent", nil)
	w := httptest.NewRecorder()
	handleGet(w, req)

	if w.Code != http.StatusNotFound {
		t.Errorf("Expected status 404, got %d", w.Code)
	}
}

func TestDelete(t *testing.T) {
	setupTest()

	req := httptest.NewRequest("POST", "/set?key=test&value=hello", nil)
	w := httptest.NewRecorder()
	handleSet(w, req)

	req = httptest.NewRequest("DELETE", "/delete?key=test", nil)
	w = httptest.NewRecorder()
	handleDelete(w, req)

	if w.Code != http.StatusOK {
		t.Errorf("Expected status 200, got %d", w.Code)
	}

	req = httptest.NewRequest("GET", "/get?key=test", nil)
	w = httptest.NewRecorder()
	handleGet(w, req)

	if w.Code != http.StatusNotFound {
		t.Errorf("Expected status 404, got %d", w.Code)
	}
}

func TestExists(t *testing.T) {
	setupTest()

	req := httptest.NewRequest("POST", "/set?key=test&value=hello", nil)
	w := httptest.NewRecorder()
	handleSet(w, req)

	req = httptest.NewRequest("GET", "/exists?key=test", nil)
	w = httptest.NewRecorder()
	handleExists(w, req)

	if w.Body.String() != "true" {
		t.Errorf("Expected 'true', got '%s'", w.Body.String())
	}

	req = httptest.NewRequest("GET", "/exists?key=nonexistent", nil)
	w = httptest.NewRecorder()
	handleExists(w, req)

	if w.Body.String() != "false" {
		t.Errorf("Expected 'false', got '%s'", w.Body.String())
	}
}

func TestTTL(t *testing.T) {
	setupTest()

	req := httptest.NewRequest("POST", "/set?key=test&value=hello&ttl=10", nil)
	w := httptest.NewRecorder()
	handleSet(w, req)

	req = httptest.NewRequest("GET", "/ttl?key=test", nil)
	w = httptest.NewRecorder()
	handleTTL(w, req)

	ttl := w.Body.String()
	if ttl == "-1" || ttl == "-2" {
		t.Errorf("Expected positive TTL, got '%s'", ttl)
	}

	req = httptest.NewRequest("GET", "/ttl?key=nonexistent", nil)
	w = httptest.NewRecorder()
	handleTTL(w, req)

	if w.Body.String() != "-1" {
		t.Errorf("Expected '-1', got '%s'", w.Body.String())
	}
}

func TestExpiredKey(t *testing.T) {
	setupTest()

	req := httptest.NewRequest("POST", "/set?key=test&value=hello&ttl=1", nil)
	w := httptest.NewRecorder()
	handleSet(w, req)

	time.Sleep(2 * time.Second)

	req = httptest.NewRequest("GET", "/get?key=test", nil)
	w = httptest.NewRecorder()
	handleGet(w, req)

	if w.Code != http.StatusNotFound {
		t.Errorf("Expected status 404 for expired key, got %d", w.Code)
	}
}

func TestKeysPrefix(t *testing.T) {
	setupTest()

	req := httptest.NewRequest("POST", "/set?key=user:1&value=a", nil)
	w := httptest.NewRecorder()
	handleSet(w, req)

	req = httptest.NewRequest("POST", "/set?key=user:2&value=b", nil)
	w = httptest.NewRecorder()
	handleSet(w, req)

	req = httptest.NewRequest("POST", "/set?key=admin:1&value=c", nil)
	w = httptest.NewRecorder()
	handleSet(w, req)

	req = httptest.NewRequest("GET", "/keys?prefix=user:", nil)
	w = httptest.NewRecorder()
	handleKeys(w, req)

	var keys []string
	json.NewDecoder(w.Body).Decode(&keys)

	if len(keys) != 2 {
		t.Errorf("Expected 2 keys, got %d", len(keys))
	}
}

func TestKeysSkipExpired(t *testing.T) {
	setupTest()

	req := httptest.NewRequest("POST", "/set?key=valid&value=a", nil)
	w := httptest.NewRecorder()
	handleSet(w, req)

	req = httptest.NewRequest("POST", "/set?key=expired&value=b&ttl=1", nil)
	w = httptest.NewRecorder()
	handleSet(w, req)

	time.Sleep(2 * time.Second)

	req = httptest.NewRequest("GET", "/keys", nil)
	w = httptest.NewRecorder()
	handleKeys(w, req)

	var keys []string
	json.NewDecoder(w.Body).Decode(&keys)

	if len(keys) != 1 {
		t.Errorf("Expected 1 key (skipping expired), got %d", len(keys))
	}
	if len(keys) > 0 && keys[0] != "valid" {
		t.Errorf("Expected 'valid' key, got '%s'", keys[0])
	}
}

func TestTransactionCommit(t *testing.T) {
	setupTest()

	req := httptest.NewRequest("POST", "/begin", nil)
	w := httptest.NewRecorder()
	handleBegin(w, req)

	if w.Code != http.StatusOK {
		t.Errorf("Expected status 200, got %d", w.Code)
	}

	txID := w.Body.String()
	if txID == "" || !strings.HasPrefix(txID, "tx_") {
		t.Errorf("Expected valid transaction ID, got '%s'", txID)
	}

	req = httptest.NewRequest("POST", "/set?key=txkey&value=txvalue&transaction_id="+txID, nil)
	w = httptest.NewRecorder()
	handleSet(w, req)

	req = httptest.NewRequest("GET", "/get?key=txkey", nil)
	w = httptest.NewRecorder()
	handleGet(w, req)

	if w.Code != http.StatusNotFound {
		t.Errorf("Expected key not found before commit, got %d", w.Code)
	}

	req = httptest.NewRequest("POST", "/commit?transaction_id="+txID, nil)
	w = httptest.NewRecorder()
	handleCommit(w, req)

	req = httptest.NewRequest("GET", "/get?key=txkey", nil)
	w = httptest.NewRecorder()
	handleGet(w, req)

	if w.Code != http.StatusOK {
		t.Errorf("Expected status 200 after commit, got %d", w.Code)
	}

	if w.Body.String() != "txvalue" {
		t.Errorf("Expected 'txvalue', got '%s'", w.Body.String())
	}
}

func TestTransactionRollback(t *testing.T) {
	setupTest()

	req := httptest.NewRequest("POST", "/begin", nil)
	w := httptest.NewRecorder()
	handleBegin(w, req)

	txID := w.Body.String()

	req = httptest.NewRequest("POST", "/set?key=txkey&value=txvalue&transaction_id="+txID, nil)
	w = httptest.NewRecorder()
	handleSet(w, req)

	req = httptest.NewRequest("POST", "/rollback?transaction_id="+txID, nil)
	w = httptest.NewRecorder()
	handleRollback(w, req)

	req = httptest.NewRequest("GET", "/get?key=txkey", nil)
	w = httptest.NewRecorder()
	handleGet(w, req)

	if w.Code != http.StatusNotFound {
		t.Errorf("Expected key not found after rollback, got %d", w.Code)
	}
}

func TestMultipleConcurrentTransactions(t *testing.T) {
	setupTest()

	req1 := httptest.NewRequest("POST", "/begin", nil)
	w1 := httptest.NewRecorder()
	handleBegin(w1, req1)
	txID1 := w1.Body.String()

	req2 := httptest.NewRequest("POST", "/begin", nil)
	w2 := httptest.NewRecorder()
	handleBegin(w2, req2)
	txID2 := w2.Body.String()

	if txID1 == txID2 {
		t.Errorf("Expected different transaction IDs, got both: %s", txID1)
	}

	req := httptest.NewRequest("POST", "/set?key=k1&value=v1&transaction_id="+txID1, nil)
	w := httptest.NewRecorder()
	handleSet(w, req)

	req = httptest.NewRequest("POST", "/set?key=k2&value=v2&transaction_id="+txID2, nil)
	w = httptest.NewRecorder()
	handleSet(w, req)

	req = httptest.NewRequest("POST", "/commit?transaction_id="+txID1, nil)
	w = httptest.NewRecorder()
	handleCommit(w, req)

	req = httptest.NewRequest("GET", "/get?key=k1", nil)
	w = httptest.NewRecorder()
	handleGet(w, req)
	if w.Code != http.StatusOK {
		t.Errorf("Expected k1 to exist after commit")
	}

	req = httptest.NewRequest("GET", "/get?key=k2", nil)
	w = httptest.NewRecorder()
	handleGet(w, req)
	if w.Code != http.StatusNotFound {
		t.Errorf("Expected k2 not to exist before commit")
	}

	req = httptest.NewRequest("POST", "/rollback?transaction_id="+txID2, nil)
	w = httptest.NewRecorder()
	handleRollback(w, req)
}

func TestDeleteInTransaction(t *testing.T) {
	setupTest()

	req := httptest.NewRequest("POST", "/set?key=delkey&value=delvalue", nil)
	w := httptest.NewRecorder()
	handleSet(w, req)

	req = httptest.NewRequest("POST", "/begin", nil)
	w = httptest.NewRecorder()
	handleBegin(w, req)
	txID := w.Body.String()

	req = httptest.NewRequest("DELETE", "/delete?key=delkey&transaction_id="+txID, nil)
	w = httptest.NewRecorder()
	handleDelete(w, req)

	req = httptest.NewRequest("POST", "/commit?transaction_id="+txID, nil)
	w = httptest.NewRecorder()
	handleCommit(w, req)

	req = httptest.NewRequest("GET", "/get?key=delkey", nil)
	w = httptest.NewRecorder()
	handleGet(w, req)

	if w.Code != http.StatusNotFound {
		t.Errorf("Expected status 404 after delete in transaction commit, got %d", w.Code)
	}
}

func TestStats(t *testing.T) {
	setupTest()

	req := httptest.NewRequest("POST", "/set?key=k1&value=v1", nil)
	w := httptest.NewRecorder()
	handleSet(w, req)

	req = httptest.NewRequest("POST", "/set?key=k2&value=v2", nil)
	w = httptest.NewRecorder()
	handleSet(w, req)

	req = httptest.NewRequest("GET", "/stats", nil)
	w = httptest.NewRecorder()
	handleStats(w, req)

	var stats struct {
		KeyCount int `json:"key_count"`
		MemUsage int `json:"mem_usage_bytes"`
	}
	json.NewDecoder(w.Body).Decode(&stats)

	if stats.KeyCount != 2 {
		t.Errorf("Expected 2 keys, got %d", stats.KeyCount)
	}

	expectedMem := len("k1") + len("v1") + len("k2") + len("v2")
	if stats.MemUsage != expectedMem {
		t.Errorf("Expected %d bytes, got %d", expectedMem, stats.MemUsage)
	}
}

func TestPersistence(t *testing.T) {
	setupTest()

	tmpfile, err := os.CreateTemp("", "test*.json")
	if err != nil {
		t.Fatal(err)
	}
	defer os.Remove(tmpfile.Name())

	req := httptest.NewRequest("POST", "/set?key=persist&value=test", nil)
	w := httptest.NewRecorder()
	handleSet(w, req)

	store.mu.RLock()
	dataCopy := make(map[string]string)
	expireCopy := make(map[string]time.Time)
	for k, v := range store.data {
		dataCopy[k] = v
	}
	for k, v := range store.expireAt {
		expireCopy[k] = v
	}
	store.mu.RUnlock()

	data := struct {
		Data     map[string]string    `json:"data"`
		ExpireAt map[string]time.Time `json:"expire_at"`
	}{
		Data:     dataCopy,
		ExpireAt: expireCopy,
	}

	file, err := os.Create(tmpfile.Name())
	if err != nil {
		t.Fatal(err)
	}
	encoder := json.NewEncoder(file)
	encoder.Encode(data)
	file.Close()

	setupTest()

	if err := store.loadFromFile(tmpfile.Name()); err != nil {
		t.Fatal(err)
	}

	req = httptest.NewRequest("GET", "/get?key=persist", nil)
	w = httptest.NewRecorder()
	handleGet(w, req)

	if w.Body.String() != "test" {
		t.Errorf("Expected 'test' after load, got '%s'", w.Body.String())
	}
}

func TestConcurrentAccess(t *testing.T) {
	setupTest()

	var wg sync.WaitGroup
	for i := 0; i < 100; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()

			key := fmt.Sprintf("key%d", i)
			value := fmt.Sprintf("value%d", i)

			req := httptest.NewRequest("POST", "/set?key="+key+"&value="+value, nil)
			w := httptest.NewRecorder()
			handleSet(w, req)

			req = httptest.NewRequest("GET", "/get?key="+key, nil)
			w = httptest.NewRecorder()
			handleGet(w, req)

			if w.Body.String() != value {
				t.Errorf("Expected '%s', got '%s'", value, w.Body.String())
			}
		}(i)
	}
	wg.Wait()
}

func TestConcurrentTransaction(t *testing.T) {
	setupTest()

	var wg sync.WaitGroup
	for i := 0; i < 50; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()

			req := httptest.NewRequest("POST", "/begin", nil)
			w := httptest.NewRecorder()
			handleBegin(w, req)
			txID := w.Body.String()

			key := fmt.Sprintf("txkey%d", i)
			value := fmt.Sprintf("txvalue%d", i)

			req = httptest.NewRequest("POST", "/set?key="+key+"&value="+value+"&transaction_id="+txID, nil)
			w = httptest.NewRecorder()
			handleSet(w, req)

			req = httptest.NewRequest("POST", "/commit?transaction_id="+txID, nil)
			w = httptest.NewRecorder()
			handleCommit(w, req)

			req = httptest.NewRequest("GET", "/get?key="+key, nil)
			w = httptest.NewRecorder()
			handleGet(w, req)

			if w.Body.String() != value {
				t.Errorf("Expected '%s', got '%s'", value, w.Body.String())
			}
		}(i)
	}
	wg.Wait()
}

func TestMethodNotAllowed(t *testing.T) {
	setupTest()

	tests := []struct {
		handler http.HandlerFunc
		method  string
		path    string
	}{
		{handleSet, "GET", "/set"},
		{handleGet, "POST", "/get"},
		{handleDelete, "GET", "/delete"},
		{handleExists, "POST", "/exists"},
		{handleTTL, "POST", "/ttl"},
		{handleKeys, "POST", "/keys"},
		{handleBegin, "GET", "/begin"},
		{handleCommit, "GET", "/commit"},
		{handleRollback, "GET", "/rollback"},
		{handleStats, "POST", "/stats"},
	}

	for _, tt := range tests {
		req := httptest.NewRequest(tt.method, tt.path, nil)
		w := httptest.NewRecorder()
		tt.handler(w, req)

		if w.Code != http.StatusMethodNotAllowed {
			t.Errorf("Expected status 405 for %s %s, got %d", tt.method, tt.path, w.Code)
		}
	}
}

func TestBadRequest(t *testing.T) {
	setupTest()

	tests := []struct {
		handler http.HandlerFunc
		method  string
		path    string
	}{
		{handleSet, "POST", "/set"},
		{handleGet, "GET", "/get"},
		{handleDelete, "DELETE", "/delete"},
		{handleExists, "GET", "/exists"},
		{handleTTL, "GET", "/ttl"},
	}

	for _, tt := range tests {
		req := httptest.NewRequest(tt.method, tt.path, nil)
		w := httptest.NewRecorder()
		tt.handler(w, req)

		if w.Code != http.StatusBadRequest {
			t.Errorf("Expected status 400 for %s %s, got %d", tt.method, tt.path, w.Code)
		}
	}
}

func TestCommitWithoutTransaction(t *testing.T) {
	setupTest()

	req := httptest.NewRequest("POST", "/commit", nil)
	w := httptest.NewRecorder()
	handleCommit(w, req)

	if w.Code != http.StatusBadRequest {
		t.Errorf("Expected status 400 for commit without transaction ID, got %d", w.Code)
	}
}

func TestRollbackWithoutTransaction(t *testing.T) {
	setupTest()

	req := httptest.NewRequest("POST", "/rollback", nil)
	w := httptest.NewRecorder()
	handleRollback(w, req)

	if w.Code != http.StatusBadRequest {
		t.Errorf("Expected status 400 for rollback without transaction ID, got %d", w.Code)
	}
}

func TestInvalidTransactionID(t *testing.T) {
	setupTest()

	req := httptest.NewRequest("POST", "/commit?transaction_id=invalid", nil)
	w := httptest.NewRecorder()
	handleCommit(w, req)

	if w.Code != http.StatusBadRequest {
		t.Errorf("Expected status 400 for invalid transaction ID, got %d", w.Code)
	}
}

func TestAllKeys(t *testing.T) {
	setupTest()

	req := httptest.NewRequest("POST", "/set?key=k1&value=v1", nil)
	w := httptest.NewRecorder()
	handleSet(w, req)

	req = httptest.NewRequest("POST", "/set?key=k2&value=v2", nil)
	w = httptest.NewRecorder()
	handleSet(w, req)

	req = httptest.NewRequest("GET", "/keys", nil)
	w = httptest.NewRecorder()
	handleKeys(w, req)

	var keys []string
	json.NewDecoder(w.Body).Decode(&keys)

	if len(keys) != 2 {
		t.Errorf("Expected 2 keys, got %d", len(keys))
	}
}

func TestTransactionWithTTL(t *testing.T) {
	setupTest()

	req := httptest.NewRequest("POST", "/begin", nil)
	w := httptest.NewRecorder()
	handleBegin(w, req)
	txID := w.Body.String()

	req = httptest.NewRequest("POST", "/set?key=ttlkey&value=ttlvalue&ttl=10&transaction_id="+txID, nil)
	w = httptest.NewRecorder()
	handleSet(w, req)

	req = httptest.NewRequest("POST", "/commit?transaction_id="+txID, nil)
	w = httptest.NewRecorder()
	handleCommit(w, req)

	req = httptest.NewRequest("GET", "/ttl?key=ttlkey", nil)
	w = httptest.NewRecorder()
	handleTTL(w, req)

	ttl := w.Body.String()
	if ttl == "-1" || ttl == "-2" {
		t.Errorf("Expected positive TTL after commit, got '%s'", ttl)
	}
}
