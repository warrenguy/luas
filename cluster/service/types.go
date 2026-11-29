package service

import (
	"github.com/warrenguy/luas/cluster/codecs"
	"github.com/warrenguy/luas/cluster/codecs/clusterwire"
)

// Role is the role of the member that hosts the service.
type Role = codecs.Role

// Values for [Role].
const (
	RoleFollower  = codecs.RoleFollower
	RoleCandidate = codecs.RoleCandidate
	RoleLeader    = codecs.RoleLeader
)

// CloseReason is the reason a client session closed.
type CloseReason = clusterwire.CloseReason

// Values for [CloseReason].
const (
	CloseReasonClientAction  = clusterwire.CloseReason_CLIENT_ACTION
	CloseReasonServiceAction = clusterwire.CloseReason_SERVICE_ACTION
	CloseReasonTimeout       = clusterwire.CloseReason_TIMEOUT
	CloseReasonNullValue     = clusterwire.CloseReason_NULL_VALUE
)
