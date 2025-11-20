package store

import (
	"mqtt-broker/internal/model"
	"sync"
)

type MemoryStore struct {
	mu          sync.RWMutex
	subscribers map[string][]*model.Client 
}

func NewMemoryStore() *MemoryStore {
	return &MemoryStore{
		subscribers: make(map[string][]*model.Client),
	}
}

func (s *MemoryStore) Subscribe(topic string, client *model.Client) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.subscribers[topic] = append(s.subscribers[topic], client)
}

func (s *MemoryStore) GetSubscribers(topic string) []*model.Client {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.subscribers[topic]
}

func (s *MemoryStore) RemoveClient(client *model.Client) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for topic, clients := range s.subscribers {
		var newClients []*model.Client
		for _, c := range clients {
			if c != client {
				newClients = append(newClients, c)
			}
		}
		s.subscribers[topic] = newClients
	}
}
