package core

import (
	"bufio"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"sync"
)

type recordInfo struct {
	Index int64
	Size  int
}

type Partition struct {
	Name          string
	File          *os.File
	Lock          sync.RWMutex
	CurrentOffset uint64
	Index         map[uint64]recordInfo
}

func NewPartition(name string) (*Partition, error) {
	fileName := fmt.Sprintf("/tmp/kafka_poc_%s.log", name)
	file, err := os.OpenFile(fileName, os.O_APPEND|os.O_CREATE|os.O_RDWR, 0644)
	if err != nil {
		return nil, fmt.Errorf("failure on to create new partition %s: %v", name, err)
	}

	return &Partition{
		Name:  name,
		File:  file,
		Index: map[uint64]recordInfo{},
	}, nil
}

func (p *Partition) Append(msg []byte) (uint64, error) {
	if len(msg) == 0 {
		return 0, errors.New("not allow save empty message")
	}

	p.Lock.Lock()
	defer p.Lock.Unlock()

	stat, _ := p.File.Stat()
	currentPos := stat.Size()

	payload := append(msg, '\n')

	if _, err := p.File.Write(payload); err != nil {
		return 0, err
	}

	p.CurrentOffset++
	p.Index[p.CurrentOffset] = recordInfo{
		Index: currentPos,
		Size:  len(payload),
	}
	return p.CurrentOffset, nil
}

func (p *Partition) Fetch(offset uint64) ([]byte, error) {
	p.Lock.RLock()
	info, exist := p.Index[offset]
	p.Lock.RUnlock()

	if !exist {
		return nil, fmt.Errorf("offset %d not found", offset)
	}

	slog.Info("message found in index", "index", info)

	buffer := make([]byte, info.Size)

	_, err := p.File.ReadAt(buffer, info.Index)
	if err != nil {
		return nil, err
	}

	return buffer[:len(buffer)-1], nil
}

func (p *Partition) RecoverIndex() error {
	p.File.Seek(0, 0)
	reader := bufio.NewReader(p.File)

	var (
		currentPos     int64  = 0
		offsetRecovery uint64 = 0
	)

	for {
		line, err := reader.ReadBytes('\n')
		if err != nil {
			break
		}

		size := len(line)
		offsetRecovery++

		p.Index[offsetRecovery] = recordInfo{
			Index: currentPos,
			Size:  size,
		}

		currentPos += int64(size)
	}

	p.CurrentOffset = offsetRecovery

	p.File.Seek(0, 2)

	return nil
}
