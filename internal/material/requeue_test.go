package material

import (
	"github.com/twmb/franz-go/pkg/kgo"
	"testing"
)

func TestMixedRequeueCommitExcluded(t *testing.T) {
	a := &kgo.Record{}
	b := &kgo.Record{Headers: []kgo.RecordHeader{{Key: "requeued_from", Value: []byte("dd.notify.quarantine-0:3")}}}
	if containsRequeue([]*kgo.Record{a}) || !containsRequeue([]*kgo.Record{a, b}) {
		t.Fatal("batch classification")
	}
}
