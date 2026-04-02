package core

import "sync"

type Broker struct {
	Topics  map[string]*Partition
	MapLock sync.RWMutex
}

func NewBroker() *Broker {
	return &Broker{
		Topics: map[string]*Partition{},
	}
}

func (b *Broker) findByTopic(topicName string) *Partition {
	b.MapLock.RLock()
	part, exists := b.Topics[topicName]
	b.MapLock.RUnlock()
	if exists {
		return part
	}
	return nil
}

func (b *Broker) GetOrCreatePartition(topicName string) (*Partition, error) {
	if partition := b.findByTopic(topicName); partition != nil {
		return partition, nil
	}

	b.MapLock.Lock()
	defer b.MapLock.Unlock()

	newPart, err := NewPartition(topicName)
	if err != nil {
		return nil, err
	}

	newPart.RecoverIndex()

	b.Topics[topicName] = newPart
	return newPart, nil
}
