package main

import (
	"sort"
)

type signalProtocolEvidence struct {
	Protocol string `json:"protocol"`
	ObservedSessions int `json:"observed_sessions"`
	ChangedSessions int `json:"changed_sessions"`
	ChangedPhases int `json:"changed_phases"`
	Repeatable bool `json:"repeatable"`
}

type signalEventAttribution struct {
	CandidateID int64 `json:"candidate_id"`
	CANID string `json:"can_id"`
	Format string `json:"format"`
	StartBit int `json:"start_bit"`
	BitLength int `json:"bit_length"`
	Classification string `json:"classification"`
	Reason string `json:"reason"`
	BaselineActive bool `json:"baseline_active"`
	BaselineActiveStates []string `json:"baseline_active_states"`
	BaselineObservedStates []string `json:"baseline_observed_states"`
	BaselineComplete bool `json:"baseline_complete"`
	Protocols []signalProtocolEvidence `json:"protocols"`
	RepeatableProtocols int `json:"repeatable_protocols"`
	NegativeControlProtocols int `json:"negative_control_protocols"`
	RelationshipCount int `json:"relationship_count"`
	GroupIDs []string `json:"group_ids"`
	TemporalRoles []string `json:"temporal_roles"`
}

type eventProtocolSession struct {
	observed bool
	changed bool
	changedPhases map[string]struct{}
}

type eventCandidateEvidence struct {
	metadata signalContextObservation
	protocols map[string]map[int64]*eventProtocolSession
	baselineStates map[string]bool
	baselineObservedStates map[string]bool
}

// assessSignalEventAttribution compares each candidate against its own ignition
// baseline and every completed controlled protocol. A protocol is considered a
// negative control only when it has at least two independent observations and
// the candidate remained unchanged in all of them.
func assessSignalEventAttribution(observations []signalContextObservation, relationships []signalRelationship, groups []signalGroup) []signalEventAttribution {
	candidates := make(map[int64]*eventCandidateEvidence)
	for _, item := range observations {
		evidence := candidates[item.CandidateID]
		if evidence == nil {
			evidence = &eventCandidateEvidence{
				metadata: item,
				protocols: make(map[string]map[int64]*eventProtocolSession),
				baselineStates: make(map[string]bool),
				baselineObservedStates: make(map[string]bool),
			}
			candidates[item.CandidateID] = evidence
		}
		if item.ContextType == "baseline" {
			if item.ReferenceState != "" && item.ReferenceState != "transition" {
				evidence.baselineObservedStates[item.ReferenceState] = true
			}
			if item.ReferenceState != "" && item.ReferenceState != "transition" &&
				(item.TransitionCount > 0 || item.ChangeRate > 0.005) {
				evidence.baselineStates[item.ReferenceState] = true
			}
			continue
		}
		if item.ContextType != "training" || item.TrainingSessionID <= 0 || item.Protocol == "" {
			continue
		}
		if evidence.protocols[item.Protocol] == nil {
			evidence.protocols[item.Protocol] = make(map[int64]*eventProtocolSession)
		}
		session := evidence.protocols[item.Protocol][item.TrainingSessionID]
		if session == nil {
			session = &eventProtocolSession{changedPhases: make(map[string]struct{})}
			evidence.protocols[item.Protocol][item.TrainingSessionID] = session
		}
		session.observed = true
		if item.TransitionCount > 0 || item.ChangeRate > 0.005 {
			session.changed = true
			session.changedPhases[item.PhaseKey] = struct{}{}
		}
	}

	relationshipCounts := make(map[int64]int)
	for _, relationship := range relationships {
		if relationship.EvidenceStatus != "repeatable" { continue }
		relationshipCounts[relationship.CandidateAID]++
		relationshipCounts[relationship.CandidateBID]++
	}
	groupIDs := make(map[int64][]string)
	groupRoles := make(map[int64]map[string]struct{})
	for _, group := range groups {
		for _, member := range group.Members {
			groupIDs[member.CandidateID] = append(groupIDs[member.CandidateID], group.ID)
			if groupRoles[member.CandidateID] == nil {
				groupRoles[member.CandidateID] = make(map[string]struct{})
			}
			if member.TemporalRole != "" {
				groupRoles[member.CandidateID][member.TemporalRole] = struct{}{}
			}
		}
	}

	result := make([]signalEventAttribution, 0, len(candidates))
	for candidateID, evidence := range candidates {
		item := signalEventAttribution{
			CandidateID: candidateID,
			CANID: evidence.metadata.CANID,
			Format: evidence.metadata.Format,
			StartBit: evidence.metadata.StartBit,
			BitLength: evidence.metadata.BitLength,
			BaselineActiveStates: make([]string, 0, len(evidence.baselineStates)),
			BaselineObservedStates: make([]string, 0, len(evidence.baselineObservedStates)),
			RelationshipCount: relationshipCounts[candidateID],
			GroupIDs: append([]string(nil), groupIDs[candidateID]...),
		}
		for state := range evidence.baselineStates {
			item.BaselineActiveStates = append(item.BaselineActiveStates, state)
		}
		for state := range evidence.baselineObservedStates {
			item.BaselineObservedStates = append(item.BaselineObservedStates, state)
		}
		sort.Strings(item.BaselineObservedStates)
		item.BaselineComplete = containsBaselineState(item.BaselineObservedStates, "position_0") &&
			containsBaselineState(item.BaselineObservedStates, "position_1") &&
			containsBaselineState(item.BaselineObservedStates, "position_2")
		sort.Strings(item.BaselineActiveStates)
		item.BaselineActive = len(item.BaselineActiveStates) > 0
		for role := range groupRoles[candidateID] {
			item.TemporalRoles = append(item.TemporalRoles, role)
		}
		sort.Strings(item.TemporalRoles)
		sort.Strings(item.GroupIDs)

		protocolNames := make([]string, 0, len(evidence.protocols))
		for protocol := range evidence.protocols {
			protocolNames = append(protocolNames, protocol)
		}
		sort.Strings(protocolNames)
		for _, protocol := range protocolNames {
			sessions := evidence.protocols[protocol]
			protocolEvidence := signalProtocolEvidence{Protocol: protocol}
			for _, session := range sessions {
				if !session.observed { continue }
				protocolEvidence.ObservedSessions++
				if session.changed {
					protocolEvidence.ChangedSessions++
					protocolEvidence.ChangedPhases += len(session.changedPhases)
				}
			}
			protocolEvidence.Repeatable = protocolEvidence.ChangedSessions >= 2
			if protocolEvidence.ObservedSessions > 0 {
				item.Protocols = append(item.Protocols, protocolEvidence)
			}
			if protocolEvidence.Repeatable {
				item.RepeatableProtocols++
			} else if protocolEvidence.ObservedSessions >= 2 && protocolEvidence.ChangedSessions == 0 {
				item.NegativeControlProtocols++
			}
		}

		switch {
		case item.BaselineActive:
			item.Classification = "background_confounded"
			item.Reason = "The signal changes during the saved ignition baseline (" + joinEvidenceNames(item.BaselineActiveStates) + "). Test activity cannot yet be separated confidently from background vehicle activity."
		case !item.BaselineComplete:
			item.Classification = "insufficient_baseline_coverage"
			item.Reason = "The candidate does not have observations across all three settled ignition baseline states. Event specificity is withheld until baseline coverage is complete."
		case item.RepeatableProtocols > 1:
			item.Classification = "multi_event_associated"
			item.Reason = "The signal changes repeatably in more than one controlled protocol. It may be a shared system response or a signal used by multiple functions; no single control can be attributed."
		case item.RepeatableProtocols == 1 && item.NegativeControlProtocols >= 2:
			item.Classification = "event_specific_repeatable"
			item.Reason = "The signal changes in the same controlled protocol in at least two independent sessions, remains stable in at least two other protocols with repeated observations, and is stable in the saved ignition baseline. This is strong event-specific evidence, not proof of a physical switch or transmitting module."
		case item.RepeatableProtocols == 1:
			item.Classification = "event_associated_repeatable"
			item.Reason = "The signal changes in the same controlled protocol in at least two independent sessions, but there are not yet enough stable unrelated protocols to establish event specificity."
		case len(item.Protocols) > 0:
			item.Classification = "candidate_or_inconclusive"
			item.Reason = "The available controlled observations do not yet show repeatable event-specific behaviour across independent sessions."
		default:
			item.Classification = "insufficient_evidence"
			item.Reason = "There are not enough compatible baseline and controlled-test observations to assess event specificity."
		}
		result = append(result, item)
	}
	sort.Slice(result, func(i, j int) bool {
		rank := func(value string) int {
			switch value {
			case "event_specific_repeatable": return 0
			case "event_associated_repeatable": return 1
			case "multi_event_associated": return 2
			case "background_confounded": return 3
			case "candidate_or_inconclusive": return 4
			default: return 5
			}
		}
		if rank(result[i].Classification) == rank(result[j].Classification) {
			if result[i].RelationshipCount == result[j].RelationshipCount {
				return result[i].CandidateID < result[j].CandidateID
			}
			return result[i].RelationshipCount > result[j].RelationshipCount
		}
		return rank(result[i].Classification) < rank(result[j].Classification)
	})
	return result
}

func joinEvidenceNames(values []string) string {
	switch len(values) {
	case 0:
		return "no settled ignition states"
	case 1:
		return values[0]
	default:
		result := values[0]
		for i := 1; i < len(values); i++ {
			if i == len(values)-1 {
				result += " and " + values[i]
			} else {
				result += ", " + values[i]
			}
		}
		return result
	}
}

func containsBaselineState(states []string, target string) bool {
	for _, state := range states { if state == target { return true } }
	return false
}
