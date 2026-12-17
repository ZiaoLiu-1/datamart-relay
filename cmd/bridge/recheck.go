package main

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"time"

	"datamart-relay/internal/source"
)

// Recheck is scoped to the experiment's two data topics. A receipt cannot
// select the broker, name an arbitrary Kafka topic or trigger a remote fetch.
func recheck(ctx context.Context, brokers []string, path string) error {
	b, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	var r struct {
		Binding         string `json:"binding"`
		CapOffset       int64  `json:"cap_offset"`
		CapPartition    int32  `json:"cap_partition"`
		CapDigest       string `json:"cap_sha256"`
		NoticeOffset    int64  `json:"notice_offset"`
		NoticePartition int32  `json:"notice_partition"`
		NoticeDigest    string `json:"notice_sha256"`
	}
	if err := json.Unmarshal(b, &r); err != nil {
		return err
	}
	topic, partition, offset, digest := capTopic, r.CapPartition, r.CapOffset, r.CapDigest
	switch r.Binding {
	case source.ObservationBinding:
		topic, partition, offset, digest = observationTopic, r.NoticePartition, r.NoticeOffset, r.NoticeDigest
	case source.Binding:
	default:
		return errors.New("unrecognized source binding")
	}
	if partition < 0 || offset < 0 || len(digest) != 64 {
		return errors.New("invalid receipt")
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	raw, err := readAt(ctx, brokers, topic, partition, offset)
	if err != nil {
		return err
	}
	if fmt.Sprintf("%x", sha256.Sum256(raw)) != digest {
		return errors.New("saved digest and stored Kafka bytes differ")
	}
	if topic == capTopic {
		if _, err := source.ParseCAP(raw); err != nil {
			return err
		}
	}
	fmt.Printf("Verified %s partition %d offset %d (%d bytes, SHA-256 %s)\n", topic, partition, offset, len(raw), digest)
	return nil
}
