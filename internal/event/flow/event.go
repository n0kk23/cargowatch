package flow

import (
	"net/netip"
	"time"
)

type Protocol string

const (
	TCP             Protocol = "tcp"
	UDP             Protocol = "udp"
	SCTP            Protocol = "sctp"
	ICMPv4          Protocol = "icmpv4"
	ICMPv6          Protocol = "icmpv6"
	VRRP            Protocol = "vrrp"
	IGMP            Protocol = "igmp"
	UnknownProtocol Protocol = "unknown"
)

func (p Protocol) Valid() bool {
	switch p {
	case TCP, UDP, SCTP, ICMPv4, ICMPv6, VRRP, IGMP, UnknownProtocol:
		return true
	}
	return false
}

type Verdict string

const (
	Forwarded      Verdict = "FORWARDED"
	Dropped        Verdict = "DROPPED"
	Error          Verdict = "ERROR"
	Audit          Verdict = "AUDIT"
	Redirected     Verdict = "REDIRECTED"
	Traced         Verdict = "TRACED"
	Translated     Verdict = "TRANSLATED"
	UnknownVerdict Verdict = "VERDICT_UNKNOWN"
)

func (v Verdict) Valid() bool {
	switch v {
	case Forwarded, Dropped, Error, Audit, Redirected, Traced, Translated, UnknownVerdict:
		return true
	}
	return false
}

type Endpoint struct {
	IP        netip.Addr `json:"ip"`
	Port      *uint16    `json:"port,omitempty"`
	Namespace string     `json:"namespace,omitempty"`
	PodName   string     `json:"podName,omitempty"`
}

type Observation struct {
	ID          string    `json:"id"`
	ObservedAt  time.Time `json:"observedAt"`
	Node        string    `json:"node"`
	Verdict     Verdict   `json:"verdict"`
	DropReason  string    `json:"dropReason,omitempty"`
	Protocol    Protocol  `json:"protocol"`
	Source      Endpoint  `json:"source"`
	Destination Endpoint  `json:"destination"`
}

type Event struct {
	ClusterID string `json:"clusterId"`
	Observation
}
