package domain

import (
	"errors"
	"math"
	"strings"
	"time"
)

var (
	ErrStaffRequired        = errors.New("staff user ID is required")
	ErrTargetRequired       = errors.New("reassignment target is required")
	ErrTargetIDRequired     = errors.New("reassignment target ID is required")
	ErrInvalidRoutePosition = errors.New("route position must be a ratio from 0 to 1 on a route")
	ErrNotReassignedStaff   = errors.New("only the reassigned staff can acknowledge or arrive at a reassignment")
	ErrReassignmentRegress  = errors.New("reassignment status cannot move backward")
)

type ReassignmentID string

func NewReassignmentID() (ReassignmentID, error) {
	id, err := newPublicID()
	if err != nil {
		return "", err
	}

	return ReassignmentID(id), nil
}

func ParseReassignmentID(value string) (ReassignmentID, error) {
	id, err := parsePublicID(value)
	if err != nil {
		return "", err
	}

	return ReassignmentID(id), nil
}

type TargetKind string

const (
	TargetObservationPoint TargetKind = "observation_point"
	TargetGatePoint        TargetKind = "gate_point"
	TargetGraphPoint       TargetKind = "graph_point"
	TargetGraphRoute       TargetKind = "graph_route"
)

type ReassignmentTarget struct {
	kind          TargetKind
	id            string
	routePosition *float64
}

func NewReassignmentTarget(kind TargetKind, id string, routePosition *float64) (ReassignmentTarget, error) {
	switch kind {
	case TargetObservationPoint, TargetGatePoint, TargetGraphPoint, TargetGraphRoute:
	default:
		return ReassignmentTarget{}, ErrTargetRequired
	}

	id = strings.TrimSpace(id)
	if id == "" {
		return ReassignmentTarget{}, ErrTargetIDRequired
	}

	if routePosition != nil {
		position := *routePosition
		if kind != TargetGraphRoute || math.IsNaN(position) || position < 0 || position > 1 {
			return ReassignmentTarget{}, ErrInvalidRoutePosition
		}

		routePosition = &position
	}

	return ReassignmentTarget{kind: kind, id: id, routePosition: routePosition}, nil
}

func (t ReassignmentTarget) Kind() TargetKind {
	return t.kind
}

func (t ReassignmentTarget) ID() string {
	return t.id
}

func (t ReassignmentTarget) RoutePosition() (float64, bool) {
	if t.routePosition == nil {
		return 0, false
	}

	return *t.routePosition, true
}

type ReassignmentStatus string

const (
	ReassignmentDirected     ReassignmentStatus = "directed"
	ReassignmentAcknowledged ReassignmentStatus = "acknowledged"
	ReassignmentArrived      ReassignmentStatus = "arrived"
)

var reassignmentProgress = map[ReassignmentStatus]int{
	ReassignmentDirected:     0,
	ReassignmentAcknowledged: 1,
	ReassignmentArrived:      2,
}

type Reassignment struct {
	ID             ReassignmentID
	TenantPublicID string
	EventID        string
	StaffUserID    string
	Target         ReassignmentTarget
	Status         ReassignmentStatus
	DirectedAt     time.Time
}

func DirectReassignment(
	tenantPublicID, eventID, staffUserID string,
	target ReassignmentTarget,
	directedAt time.Time,
) (Reassignment, error) {
	tenantPublicID, eventID, err := requireScope(tenantPublicID, eventID)
	if err != nil {
		return Reassignment{}, err
	}

	staffUserID = strings.TrimSpace(staffUserID)
	if staffUserID == "" {
		return Reassignment{}, ErrStaffRequired
	}

	if target.kind == "" {
		return Reassignment{}, ErrTargetRequired
	}

	id, err := NewReassignmentID()
	if err != nil {
		return Reassignment{}, err
	}

	return Reassignment{
		ID:             id,
		TenantPublicID: tenantPublicID,
		EventID:        eventID,
		StaffUserID:    staffUserID,
		Target:         target,
		Status:         ReassignmentDirected,
		DirectedAt:     directedAt,
	}, nil
}

func (r Reassignment) Acknowledge(staffUserID string) (Reassignment, bool, error) {
	return r.advance(staffUserID, ReassignmentAcknowledged)
}

func (r Reassignment) Arrive(staffUserID string) (Reassignment, bool, error) {
	return r.advance(staffUserID, ReassignmentArrived)
}

func (r Reassignment) advance(staffUserID string, to ReassignmentStatus) (Reassignment, bool, error) {
	if staffUserID != r.StaffUserID {
		return r, false, ErrNotReassignedStaff
	}

	switch from := reassignmentProgress[r.Status]; {
	case from == reassignmentProgress[to]:
		return r, false, nil
	case from > reassignmentProgress[to]:
		return r, false, ErrReassignmentRegress
	}

	r.Status = to

	return r, true, nil
}
