package console

import (
	"slices"
	"strings"
	"time"

	pb_meta "github.com/satyam709/distributed-fs/gen/proto/metadata/v1"
)

// Event types sent to the UI over /api/events.
const (
	EventNodeAdded          = "node_added"
	EventNodeRemoved        = "node_removed"
	EventNodeStatusChanged  = "node_status_changed"
	EventLeaderChanged      = "leader_changed"
	EventRepairStarted      = "repair_started"
	EventRepairFinished     = "repair_finished"
	EventHealthChanged      = "health_changed"
	EventBackendUnavailable = "backend_unavailable"
	EventBackendRecovered   = "backend_recovered"
	// EventCluster carries a full snapshot, so state the diff events do
	// not cover (heartbeats, free space, raft indexes, repair jobs that
	// leave the poll window) stays fresh. It is not a feed event.
	EventCluster = "cluster"
)

// Repair job statuses as reported by AdminService.ListRepairJobs. Only done
// and abandoned are terminal: the scheduler retries a failed job.
const (
	repairInProgress = "in-progress"
	repairDone       = "done"
	repairAbandoned  = "abandoned"
)

// Event is one change in the cluster, as streamed to the UI.
type Event struct {
	Type string         `json:"type"`
	At   int64          `json:"at_unix_ms"`
	Data map[string]any `json:"data"`

	// snapshot is the payload of an EventCluster event, which is sent as
	// the snapshot itself rather than as an Event.
	snapshot *Snapshot
}

// Snapshot is one poll of the cluster: its status and the most recently
// updated repair jobs.
type Snapshot struct {
	Cluster *pb_meta.ClusterStatusResponse
	Repairs []*pb_meta.RepairJobInfo
}

// Diff returns the events that turn prev into next. A nil prev yields no
// events. The order is deterministic: storage nodes by ID, then the leader,
// then repair jobs by job ID, then chunk health.
//
// A repair job emits repair_started when it is first seen in-progress and
// repair_finished when it is first seen in a terminal status (done or
// abandoned), whether or not it was seen before. Failed is not terminal:
// the scheduler retries the job, so failed emits nothing and the retry
// going back in-progress emits repair_started again. Pending jobs and jobs
// that drop out of next emit nothing.
func Diff(prev, next *Snapshot) []Event {
	if prev == nil || next == nil {
		return nil
	}
	at := next.Cluster.GetGeneratedAtUnixMs()
	if at == 0 {
		at = time.Now().UnixMilli()
	}
	var evs []Event
	add := func(typ string, data map[string]any) {
		evs = append(evs, Event{Type: typ, At: at, Data: data})
	}

	// Storage nodes.
	prevNodes := nodeStatuses(prev.Cluster)
	nextNodes := nodeStatuses(next.Cluster)
	for _, id := range unionKeys(prevNodes, nextNodes) {
		from, inPrev := prevNodes[id]
		to, inNext := nextNodes[id]
		switch {
		case !inPrev:
			add(EventNodeAdded, map[string]any{"node_id": id})
		case !inNext:
			add(EventNodeRemoved, map[string]any{"node_id": id})
		case from != to:
			add(EventNodeStatusChanged, map[string]any{"node_id": id, "from": from, "to": to})
		}
	}

	// Leader.
	if from, to := prev.Cluster.GetRaft().GetLeaderId(), next.Cluster.GetRaft().GetLeaderId(); from != to {
		add(EventLeaderChanged, map[string]any{"from": from, "to": to, "term": next.Cluster.GetRaft().GetTerm()})
	}

	// Repairs.
	prevJobs := make(map[string]string, len(prev.Repairs))
	for _, j := range prev.Repairs {
		prevJobs[j.GetJobId()] = j.GetStatus()
	}
	jobs := slices.Clone(next.Repairs)
	slices.SortFunc(jobs, func(a, b *pb_meta.RepairJobInfo) int {
		return strings.Compare(a.GetJobId(), b.GetJobId())
	})
	for _, j := range jobs {
		st := j.GetStatus()
		if before, seen := prevJobs[j.GetJobId()]; seen && before == st {
			continue
		}
		data := map[string]any{
			"job_id":         j.GetJobId(),
			"chunk_id":       j.GetChunkId(),
			"source_node_id": j.GetSourceNodeId(),
			"target_node_id": j.GetTargetNodeId(),
		}
		switch st {
		case repairInProgress:
			add(EventRepairStarted, data)
		case repairDone, repairAbandoned:
			data["status"] = st
			add(EventRepairFinished, data)
		}
	}

	// Chunk health.
	ph, nh := prev.Cluster.GetChunkHealth(), next.Cluster.GetChunkHealth()
	if ph.GetHealthy() != nh.GetHealthy() || ph.GetUnderReplicated() != nh.GetUnderReplicated() || ph.GetLost() != nh.GetLost() {
		add(EventHealthChanged, map[string]any{
			"healthy":          nh.GetHealthy(),
			"under_replicated": nh.GetUnderReplicated(),
			"lost":             nh.GetLost(),
		})
	}
	return evs
}

// nodeStatuses maps each storage node's ID to its status.
func nodeStatuses(cs *pb_meta.ClusterStatusResponse) map[string]string {
	m := make(map[string]string, len(cs.GetStorageNodes()))
	for _, n := range cs.GetStorageNodes() {
		m[n.GetNodeId()] = n.GetStatus()
	}
	return m
}

// unionKeys returns the keys of a and b, sorted.
func unionKeys(a, b map[string]string) []string {
	keys := make([]string, 0, len(a)+len(b))
	for k := range a {
		keys = append(keys, k)
	}
	for k := range b {
		if _, ok := a[k]; !ok {
			keys = append(keys, k)
		}
	}
	slices.Sort(keys)
	return keys
}
