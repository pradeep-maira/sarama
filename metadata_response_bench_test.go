package sarama

import (
	"fmt"
	"testing"
)

// buildFullMetadataPayload encodes the kind of MetadataResponse a broker sends
// back for a full refresh (Metadata.Full, or the initial fetch in NewClient) on
// a cluster of a realistic production size.
func buildFullMetadataPayload(tb testing.TB, nTopics, nPartitions, nBrokers int, version int16) []byte {
	tb.Helper()

	resp := &MetadataResponse{Version: version}
	for i := range nBrokers {
		resp.AddBroker(fmt.Sprintf("broker-%d.kafka.internal:9092", i), int32(i))
	}
	for t := range nTopics {
		name := fmt.Sprintf("some.production.topic.name.v1.%d", t)
		for p := range nPartitions {
			leader := int32(p % nBrokers)
			replicas := []int32{leader, int32((p + 1) % nBrokers), int32((p + 2) % nBrokers)}
			resp.AddTopicPartition(name, int32(p), leader, replicas, replicas, []int32{}, ErrNoError)
		}
	}

	buf, err := encode(resp, nil)
	if err != nil {
		tb.Fatal(err)
	}
	return buf
}

// BenchmarkMetadataResponseDecode tracks the allocation cost of decoding a full
// metadata response. Decoding is dominated by the per-partition replica/ISR
// arrays, so this is the benchmark to watch when touching int32Arena or the
// partition slab in TopicMetadata.decode.
func BenchmarkMetadataResponseDecode(b *testing.B) {
	for _, version := range []int16{7, 11} {
		buf := buildFullMetadataPayload(b, 500, 30, 6, version)
		name := fmt.Sprintf("v%d/500topics/30partitions/%dKB", version, len(buf)/1024)
		b.Run(name, func(b *testing.B) {
			b.ReportAllocs()
			b.SetBytes(int64(len(buf)))
			for b.Loop() {
				resp := new(MetadataResponse)
				resp.Version = version
				if err := versionedDecode(buf, resp, version, nil); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// BenchmarkClientUpdateMetadataFull tracks the cost of folding a full metadata
// response into the client's cache, which happens on every background refresh
// when Metadata.Full is set.
func BenchmarkClientUpdateMetadataFull(b *testing.B) {
	const version = int16(11)

	buf := buildFullMetadataPayload(b, 500, 30, 6, version)
	resp := new(MetadataResponse)
	resp.Version = version
	if err := versionedDecode(buf, resp, version, nil); err != nil {
		b.Fatal(err)
	}

	client := &client{
		conf:                    NewConfig(),
		closer:                  make(chan none),
		closed:                  make(chan none),
		brokers:                 make(map[int32]*Broker),
		metadata:                make(map[string]topicPartitions),
		metadataTopics:          make(map[string]none),
		cachedPartitionsResults: make(map[string][maxPartitionIndex][]int32),
		coordinators:            make(map[string]int32),
		transactionCoordinators: make(map[string]int32),
	}

	b.ReportAllocs()
	for b.Loop() {
		if _, err := client.updateMetadata(resp, true); err != nil {
			b.Fatal(err)
		}
	}
}
