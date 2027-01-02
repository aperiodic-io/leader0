package leader0

import (
	"encoding/binary"
	"encoding/json"
	"os"
	"path/filepath"
	"regexp"
	"testing"
)

// damaged is ../conformance/damaged.json: bytes every client's decoders refuse (ARCHITECTURE.md
// R14), each by the decoder the client reads that kind of bytes with.
func damaged(t *testing.T) []struct {
	Name, Kind, Why, Hex string
	N                    int
} {
	t.Helper()
	b, err := os.ReadFile("../conformance/damaged.json")
	if err != nil {
		t.Fatal(err)
	}
	var f struct {
		Entries []struct {
			Name, Kind, Why, Hex string
			N                    int
		}
	}
	if err := json.Unmarshal(b, &f); err != nil {
		t.Fatal(err)
	}
	return f.Entries
}

// TestConformanceDamagedIsRefused runs every entry of the shared corpus of damage (R14): each is
// refused with an error, none read and none a panic.
func TestConformanceDamagedIsRefused(t *testing.T) {
	entries := damaged(t)
	kinds := map[string]int{}
	for _, e := range entries {
		kinds[e.Kind]++
		b := unhex(t, e.Hex)
		var err error
		switch e.Kind {
		case "batch":
			_, err = parseBatch(b)
		case "batches":
			_, _, err = (&Consumer{cursor: Cursor{}}).take(b, nil)
		case "timed_batches":
			var times []uint64
			var rest []byte
			if times, rest, err = decodeTimedBatches(b); err == nil {
				_ = times
				_, _, err = (&Consumer{cursor: Cursor{}}).take(rest, times)
			}
		case "frame_header":
			if len(b) != 13 {
				t.Fatalf("%s: a frame header of %d bytes", e.Name, len(b))
			}
			err = checkFrameLen(binary.LittleEndian.Uint32(b))
		case "acks":
			_, err = decodeAcks(b, e.N)
		case "owner":
			_, _, err = decodeOwner(b)
		default:
			t.Fatalf("%s: a kind of damage this client does not know: %s", e.Name, e.Kind)
		}
		if err == nil {
			t.Errorf("%s (%s) read", e.Name, e.Why)
		}
	}
	if len(kinds) != 6 || len(entries) < 90 {
		t.Errorf("the corpus of damage: %d entries of kinds %v", len(entries), kinds)
	}
}

// scenarios is how this client meets each scenario of ../conformance/scenarios.json: by the tests
// of this package that run it against real leader0-node processes (covers), or skipped by name
// (skip: why). The test below holds the table to the file, and each test it names to existing.
var scenarios = map[string]struct {
	covers []string
	skip   string
}{
	"C01": {covers: []string{"TestReplicasPublishTheSameEventsAndAReaderSeesEachOnceInWriterOrder"}},
	"C02": {covers: []string{"TestACommittedPositionResumesOnAnotherNode"}},
	"C03": {skip: "no test opens a reader at the end against a node"},
	"C04": {skip: "a cell has no compacted streams yet"},
	"C05": {covers: []string{"TestStreamsAreListedAndADeletedOneReadsNothing"}},
	"C06": {covers: []string{"TestATokenRefusedStoresNothingAndALargeEventReadsBack"}},
	"C07": {skip: "no test sends each codec this client writes (none, lz4, zstd) to a node and reads it back"},
	"C08": {skip: "a producer whose token is refused says ErrStillInFlight, not NotSent: TestATokenRefusedStoresNothingAndALargeEventReadsBack holds only that it fails and stores nothing"},
	"C09": {skip: "the retry's duplicate is held by unit tests (TestAppendsWaitingForANodeShareAFrameAndAnUnknownOneIsRetried), not against a node"},
	"C10": {covers: []string{"TestATakeoverHoldsEveryAcknowledgedEventAndFencesTheOwnerItSupersedes"}},
	"C11": {skip: "no test kills a node between a producer's appends"},
	"C12": {skip: "no test kills a producer's node with its window out"},
	"C13": {skip: "a stalled node's unknown batch is held by unit tests (TestAnUnknownOutcomeIsSentAgainInItsPlaceAndNoAckAfterItIsTold), not against a node"},
	"C14": {skip: "a delete sent and not answered is held by unit tests (TestADeleteGoesToOneNodeAndItsFloorSaysWhetherItTookEffect), not against a node"},
	"C15": {skip: "a delete whose node is down is held by unit tests (TestADeleteWhoseNodeCannotBeDialledGoesToTheNext), not against a node"},
	"C16": {skip: "an owner's append a node took and did not answer is held by unit tests (TestAnAppendItsNodeDidNotAnswerIsAnOutcomeUnknown), not against a node"},
	"C17": {covers: []string{"TestAnOwnersAppendWithEveryNodeDownIsNotSentAndTheOwnerGoesOn"}},
	"C18": {covers: []string{"TestATailResumesFromItsPositionThroughAnotherNode"}},
	"C19": {covers: []string{"TestAFollowOfSeveralStreamsGoesOnWhenItsNodeIsKilled"}},
	"C20": {covers: []string{"TestAClusterOverTLSIsWrittenAndRead"}},
	"C21": {covers: []string{"TestAProducerBehindAClockAheadIsRefusedOnceThenGoesOnPastIt"}},
	"C22": {covers: []string{"TestAProducerWithARefusedTokenIsStillInFlightNamingTheRefusal"}},
}

// TestConformanceScenariosAreEnumerated holds scenarios to ../conformance/scenarios.json: each id
// of the file is covered by tests that exist here or skipped by name with why, and nothing else.
func TestConformanceScenariosAreEnumerated(t *testing.T) {
	b, err := os.ReadFile("../conformance/scenarios.json")
	if err != nil {
		t.Fatal(err)
	}
	var f struct {
		Scenarios []struct{ ID, Title string }
	}
	if err := json.Unmarshal(b, &f); err != nil {
		t.Fatal(err)
	}
	tests := map[string]bool{}
	files, _ := filepath.Glob("*_test.go")
	for _, name := range files {
		src, err := os.ReadFile(name)
		if err != nil {
			t.Fatal(err)
		}
		for _, m := range regexp.MustCompile(`(?m)^func (Test\w+)\(t \*testing\.T\)`).FindAllSubmatch(src, -1) {
			tests[string(m[1])] = true
		}
	}
	seen := map[string]bool{}
	for _, s := range f.Scenarios {
		seen[s.ID] = true
		m, ok := scenarios[s.ID]
		switch {
		case !ok:
			t.Errorf("%s (%s): neither covered nor skipped by name", s.ID, s.Title)
		case (len(m.covers) == 0) == (m.skip == ""):
			t.Errorf("%s: covered or skipped, one of the two", s.ID)
		}
		for _, c := range m.covers {
			if !tests[c] {
				t.Errorf("%s: no test %s", s.ID, c)
			}
		}
	}
	for id := range scenarios {
		if !seen[id] {
			t.Errorf("%s is no scenario of scenarios.json", id)
		}
	}
	if len(f.Scenarios) != 22 {
		t.Errorf("%d scenarios: the table above holds 22", len(f.Scenarios))
	}
}
