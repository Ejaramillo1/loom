package eventlog

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"unicode/utf8"
)

const MaxTrajectoryBytes = 8 << 20
const MaxTrajectoryEvents = 100
const maxSafeInteger = 9007199254740991

var (
	ErrTrajectoryInvalid  = errors.New("invalid trajectory")
	ErrTrajectoryConflict = errors.New("trajectory conflict")
	ErrTrajectoryGap      = errors.New("trajectory sequence gap")
	ErrTrajectoryNotFound = errors.New("trajectory not found")
	ErrTrajectoryTooLarge = errors.New("trajectory payload too large")
	ErrTrajectoryDenied   = errors.New("trajectory access denied")
	projectPattern        = regexp.MustCompile("^[A-Za-z0-9._-]{1,256}$")
	tracePattern          = regexp.MustCompile("^trj_[a-f0-9]{64}$")
	uuidPattern           = regexp.MustCompile("^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$")
)

type TrajectoryMetadata struct {
	Project               string `json:"project"`
	TraceID               string `json:"traceId"`
	SourceInstanceID      string `json:"sourceInstanceId"`
	SourceSessionID       string `json:"sourceSessionId"`
	RootSourceSessionID   string `json:"rootSourceSessionId"`
	ParentSourceSessionID string `json:"parentSourceSessionId,omitempty"`
	SourceFormatVersion   int32  `json:"sourceFormatVersion"`
	SchemaVersion         int32  `json:"schemaVersion"`
	HeaderJSON            string `json:"headerJson"`
	InheritedEventCount   int64  `json:"inheritedEventCount,string"`
	LoomSessionID         string `json:"loomSessionId,omitempty"`
	RootTraceID           string `json:"rootTraceId"`
	NextSeq               int64  `json:"nextSeq,string"`
	CreatedAt             string `json:"createdAt"`
	UpdatedAt             string `json:"updatedAt"`
}
type TrajectoryEventInput struct {
	EventJSON string `json:"eventJson"`
}
type TrajectoryEvent struct {
	SourceSeq    int64  `json:"sourceSeq,string"`
	EventType    string `json:"eventType"`
	OccurredAtMS int64  `json:"occurredAtMs,string"`
	EventJSON    string `json:"eventJson"`
	ContentHash  string `json:"contentHash"`
	RecordedAt   string `json:"recordedAt"`
	EventID      string `json:"eventId"`
}
type TrajectoryAppend struct {
	Metadata TrajectoryMetadata     `json:"metadata"`
	Events   []TrajectoryEventInput `json:"events"`
}
type TrajectoryAck struct {
	Metadata          TrajectoryMetadata `json:"metadata"`
	AcceptedCount     int                `json:"acceptedCount"`
	DeduplicatedCount int                `json:"deduplicatedCount"`
}
type TrajectoryPage struct {
	Metadata              TrajectoryMetadata `json:"metadata"`
	Events                []TrajectoryEvent  `json:"events"`
	NextCursor            string             `json:"nextCursor"`
	HasMore               bool               `json:"hasMore"`
	SnapshotHighWatermark int64              `json:"snapshotHighWatermark,string"`
	Coverage              string             `json:"coverage"`
}
type TrajectoryList struct {
	Trajectories []TrajectoryMetadata `json:"trajectories"`
	NextCursor   string               `json:"nextCursor"`
	HasMore      bool                 `json:"hasMore"`
}
type TrajectoryStore interface {
	AppendBatch(context.Context, string, TrajectoryAppend) (TrajectoryAck, error)
	Get(context.Context, string, string, string) (TrajectoryMetadata, error)
	List(context.Context, string, string, string, string, int) (TrajectoryList, error)
	ReadPage(context.Context, string, string, string, string, int) (TrajectoryPage, error)
}

func digest(s string) string { h := sha256.Sum256([]byte(s)); return hex.EncodeToString(h[:]) }
func TraceID(owner, project, instance, session string) string {
	// Disable HTML escaping and retain literal Unicode, matching the compact JSON array contract.
	var b strings.Builder
	enc := json.NewEncoder(&b)
	enc.SetEscapeHTML(false)
	_ = enc.Encode([]string{owner, project, instance, session})
	return "trj_" + digest(strings.TrimSuffix(b.String(), "\n"))
}
func ValidTrajectoryProject(p string) bool { return projectPattern.MatchString(p) }
func ValidTraceID(id string) bool          { return tracePattern.MatchString(id) }
func validID(s string) bool {
	return len(s) > 0 && len(s) <= 1024 && utf8.ValidString(s) && !strings.ContainsRune(s, 0)
}
func ValidateTrajectory(owner string, in TrajectoryAppend) (TrajectoryMetadata, []TrajectoryEvent, error) {
	m := in.Metadata
	if owner == "" {
		return m, nil, ErrTrajectoryDenied
	}
	if len(m.HeaderJSON) > 65536 || len(in.Events) > MaxTrajectoryEvents {
		return m, nil, ErrTrajectoryTooLarge
	}
	if !ValidTrajectoryProject(m.Project) || !uuidPattern.MatchString(m.SourceInstanceID) || !validID(m.SourceSessionID) || !validID(m.RootSourceSessionID) || m.SchemaVersion != 1 || m.SourceFormatVersion != 4 || m.InheritedEventCount < 0 || m.InheritedEventCount > maxSafeInteger {
		return m, nil, ErrTrajectoryInvalid
	}
	var h struct {
		ID            string `json:"id"`
		Version       int    `json:"version"`
		CreatedAt     *int64 `json:"createdAt"`
		IsSeeded      *bool  `json:"isSeeded"`
		ParentSession string `json:"parentSession"`
		Origin        string `json:"origin"`
	}
	if !utf8.ValidString(m.HeaderJSON) || json.Unmarshal([]byte(m.HeaderJSON), &h) != nil || h.ID != m.SourceSessionID || h.Version != 4 || h.CreatedAt == nil || *h.CreatedAt < 0 || *h.CreatedAt > maxSafeInteger || h.IsSeeded == nil || (!*h.IsSeeded && m.InheritedEventCount != 0) {
		return m, nil, ErrTrajectoryInvalid
	}
	if h.Origin == "subagent" {
		if !validID(m.ParentSourceSessionID) || h.ParentSession != m.ParentSourceSessionID || m.ParentSourceSessionID == m.SourceSessionID || m.RootSourceSessionID == m.SourceSessionID {
			return m, nil, ErrTrajectoryInvalid
		}
	} else if m.ParentSourceSessionID != "" || m.RootSourceSessionID != m.SourceSessionID {
		return m, nil, ErrTrajectoryInvalid
	}
	if m.LoomSessionID != "" && !validID(m.LoomSessionID) {
		return m, nil, ErrTrajectoryInvalid
	}
	m.TraceID = TraceID(owner, m.Project, m.SourceInstanceID, m.SourceSessionID)
	m.RootTraceID = TraceID(owner, m.Project, m.SourceInstanceID, m.RootSourceSessionID)
	m.NextSeq = 0
	m.CreatedAt = ""
	m.UpdatedAt = ""
	events := make([]TrajectoryEvent, 0, len(in.Events))
	total := 0
	for i, input := range in.Events {
		raw := input.EventJSON
		total += len(raw)
		if total > MaxTrajectoryBytes {
			return m, nil, ErrTrajectoryTooLarge
		}
		var e struct {
			Type      string          `json:"type"`
			Seq       *int64          `json:"seq"`
			Time      *int64          `json:"time"`
			Data      json.RawMessage `json:"data"`
			Ignorable json.RawMessage `json:"ignorable"`
			Surface   json.RawMessage `json:"surfaceOp"`
			Sources   []int64         `json:"sourceEventSeqs"`
		}
		if !utf8.ValidString(raw) || json.Unmarshal([]byte(raw), &e) != nil || e.Type == "" || e.Seq == nil || e.Time == nil || len(e.Data) == 0 || *e.Seq < 0 || *e.Seq > maxSafeInteger || *e.Time < 0 || *e.Time > maxSafeInteger {
			return m, nil, ErrTrajectoryInvalid
		}
		if len(e.Ignorable) > 0 && string(e.Ignorable) != "true" {
			return m, nil, ErrTrajectoryInvalid
		}
		if len(e.Surface) > 0 && string(e.Surface) != "\"append\"" {
			var op struct {
				Op    string `json:"op"`
				Start *int64 `json:"startSeq"`
				End   *int64 `json:"endSeq"`
			}
			if json.Unmarshal(e.Surface, &op) != nil || op.Op != "replace" || op.Start == nil || op.End == nil || *op.Start < 0 || *op.End < *op.Start || *op.End >= *e.Seq {
				return m, nil, ErrTrajectoryInvalid
			}
		}
		for _, seq := range e.Sources {
			if seq < 0 || seq >= *e.Seq {
				return m, nil, ErrTrajectoryInvalid
			}
		}
		if i > 0 && *e.Seq != events[i-1].SourceSeq+1 {
			return m, nil, ErrTrajectoryGap
		}
		events = append(events, TrajectoryEvent{SourceSeq: *e.Seq, EventType: e.Type, OccurredAtMS: *e.Time, EventJSON: raw, ContentHash: digest(raw), EventID: fmt.Sprintf("%s:%d", m.TraceID, *e.Seq)})
	}
	return m, events, nil
}
func SameTrajectory(a, b TrajectoryMetadata) bool {
	a.NextSeq, b.NextSeq = 0, 0
	a.CreatedAt, b.CreatedAt = "", ""
	a.UpdatedAt, b.UpdatedAt = "", ""
	return a == b
}
func TrajectoryLimit(n int) int {
	if n <= 0 {
		return 50
	}
	if n > 100 {
		return 100
	}
	return n
}
func EncodeTrajectoryCursor(v any) string {
	b, _ := json.Marshal(v)
	return base64.RawURLEncoding.EncodeToString(b)
}
func DecodeTrajectoryCursor(s string, v any) error {
	if len(s) > 4096 {
		return ErrTrajectoryInvalid
	}
	b, e := base64.RawURLEncoding.DecodeString(s)
	if e != nil || json.Unmarshal(b, v) != nil {
		return ErrTrajectoryInvalid
	}
	return nil
}
