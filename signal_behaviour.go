package main

import (
	"fmt"
	"sort"
	"strings"
)

type signalBehaviourHypothesis struct {
	CandidateID int64 `json:"candidate_id"`
	CANID string `json:"can_id"`
	Format string `json:"format"`
	StartBit int `json:"start_bit"`
	BitLength int `json:"bit_length"`
	Classification string `json:"classification"`
	EvidenceTier string `json:"evidence_tier"`
	Protocols []string `json:"protocols"`
	SupportingSessions int `json:"supporting_sessions"`
	RepeatableRelationships int `json:"repeatable_relationships"`
	GroupIDs []string `json:"group_ids"`
	TemporalRoles []string `json:"temporal_roles"`
	EvidenceFlags []string `json:"evidence_flags"`
	Reason string `json:"reason"`
}

type behaviourCandidateEvidence struct {
	metadata signalContextObservation
	protocols map[string]map[int64]struct{}
	supportingSessions map[int64]struct{}
	repeatableStateMapping bool
	inconsistentStateMapping bool
	singleSessionStateMapping bool
	repeatablePulse bool
	repeatablePeriodic bool
	repeatableMultistate bool
	repeatableRelationships int
	groupIDs map[string]struct{}
	temporalRoles map[string]struct{}
}

func assessVehicleBehaviourHypotheses(
	observations []signalContextObservation,
	attributions []signalEventAttribution,
	stateInterpretations []signalStateInterpretation,
	relationships []signalRelationship,
	groups []signalGroup,
) []signalBehaviourHypothesis {
	candidates := make(map[int64]*behaviourCandidateEvidence)
	get := func(id int64, metadata signalContextObservation) *behaviourCandidateEvidence {
		item := candidates[id]
		if item == nil {
			item = &behaviourCandidateEvidence{
				metadata: metadata,
				protocols: make(map[string]map[int64]struct{}),
				supportingSessions: make(map[int64]struct{}),
				groupIDs: make(map[string]struct{}),
				temporalRoles: make(map[string]struct{}),
			}
			candidates[id] = item
		}
		return item
	}
	for _, observation := range observations {
		item := get(observation.CandidateID, observation)
		if observation.ContextType == "training" && observation.TrainingSessionID > 0 && observation.Protocol != "" {
			if item.protocols[observation.Protocol] == nil {
				item.protocols[observation.Protocol] = make(map[int64]struct{})
			}
			item.protocols[observation.Protocol][observation.TrainingSessionID] = struct{}{}
			item.supportingSessions[observation.TrainingSessionID] = struct{}{}
		}
		if observation.MomentaryPulseClassification == "repeatable_momentary_pulse" {
			item.repeatablePulse = true
		}
		if observation.PeriodicClassification == "repeatable_periodic_toggle" {
			item.repeatablePeriodic = true
		}
		if observation.StateEncodingClassification == "repeatable_multistate_encoding" {
			item.repeatableMultistate = true
		}
	}
	attributionByID := make(map[int64]signalEventAttribution, len(attributions))
	for _, attribution := range attributions {
		attributionByID[attribution.CandidateID] = attribution
	}
	for _, interpretation := range stateInterpretations {
		item := get(interpretation.CandidateID, signalContextObservation{
			CandidateID: interpretation.CandidateID, CANID: interpretation.CANID,
			Format: interpretation.Format, StartBit: interpretation.StartBit,
			BitLength: interpretation.BitLength,
		})
		switch interpretation.Classification {
		case "repeatable_state_mapping":
			item.repeatableStateMapping = true
		case "inconsistent_state_mapping":
			item.inconsistentStateMapping = true
		case "state_mapping_candidate":
			item.singleSessionStateMapping = true
		}
	}
	for _, relationship := range relationships {
		if relationship.EvidenceStatus != "repeatable" {
			continue
		}
		for _, id := range []int64{relationship.CandidateAID, relationship.CandidateBID} {
			item := get(id, signalContextObservation{CandidateID:id})
			item.repeatableRelationships++
		}
	}
	for _, group := range groups {
		for _, member := range group.Members {
			item := get(member.CandidateID, signalContextObservation{
				CandidateID: member.CandidateID, CANID: member.CANID,
				Format: member.Format, StartBit: member.StartBit, BitLength: member.BitLength,
			})
			item.groupIDs[group.ID] = struct{}{}
			if member.TemporalRole != "" {
				item.temporalRoles[member.TemporalRole] = struct{}{}
			}
		}
	}

	result := make([]signalBehaviourHypothesis, 0, len(candidates))
	for id, evidence := range candidates {
		metadata := evidence.metadata
		attribution := attributionByID[id]
		item := signalBehaviourHypothesis{
			CandidateID:id, CANID:metadata.CANID, Format:metadata.Format,
			StartBit:metadata.StartBit, BitLength:metadata.BitLength,
			RepeatableRelationships:evidence.repeatableRelationships,
			SupportingSessions:len(evidence.supportingSessions),
		}
		for protocol, sessions := range evidence.protocols {
			if len(sessions) >= 2 {
				item.Protocols = append(item.Protocols, protocol)
			}
		}
		for groupID := range evidence.groupIDs { item.GroupIDs = append(item.GroupIDs, groupID) }
		for role := range evidence.temporalRoles { item.TemporalRoles = append(item.TemporalRoles, role) }
		sort.Strings(item.Protocols)
		sort.Strings(item.GroupIDs)
		sort.Strings(item.TemporalRoles)
		if attribution.BaselineActive { item.EvidenceFlags = append(item.EvidenceFlags, "baseline_activity") }
		if attribution.Classification == "event_specific_repeatable" { item.EvidenceFlags = append(item.EvidenceFlags, "repeatable_event_specificity") }
		if evidence.repeatableStateMapping { item.EvidenceFlags = append(item.EvidenceFlags, "repeatable_numeric_state_mapping") }
		if evidence.inconsistentStateMapping { item.EvidenceFlags = append(item.EvidenceFlags, "conflicting_state_mappings") }
		if evidence.repeatablePulse { item.EvidenceFlags = append(item.EvidenceFlags, "repeatable_momentary_pulse") }
		if evidence.repeatablePeriodic { item.EvidenceFlags = append(item.EvidenceFlags, "repeatable_periodic_timing") }
		if evidence.repeatableMultistate { item.EvidenceFlags = append(item.EvidenceFlags, "repeatable_multistate_encoding") }
		if evidence.repeatableRelationships > 0 { item.EvidenceFlags = append(item.EvidenceFlags, "repeatable_cross_signal_relationships") }
		if len(item.GroupIDs) > 0 { item.EvidenceFlags = append(item.EvidenceFlags, "repeatable_signal_group") }
		sort.Strings(item.EvidenceFlags)

		_, laterRole := evidence.temporalRoles["Later-changing signal"]
		_, synchronousRole := evidence.temporalRoles["Near-synchronous participant"]
		switch {
		case attribution.BaselineActive || attribution.Classification == "background_confounded":
			item.Classification = "background_confounded"
			item.EvidenceTier = "confounded"
			item.Reason = "This candidate also changes during the saved ignition baseline. Its controlled-test activity cannot be cleanly separated from background vehicle activity."
		case evidence.inconsistentStateMapping:
			item.Classification = "inconsistent_state_mapping"
			item.EvidenceTier = "conflicted"
			item.Reason = "Complete guided state cycles produced conflicting numeric mappings across independent sessions. The system deliberately withholds a single interpretation."
		case laterRole && evidence.repeatableRelationships > 0:
			item.Classification = "possible_downstream_or_status_response"
			item.EvidenceTier = "repeatable"
			item.Reason = "This candidate repeatedly changes after another signal in the same controlled event. It may be a dependent response or status feedback; temporal order alone does not prove causation."
		case synchronousRole && evidence.repeatableRelationships > 0:
			item.Classification = "shared_event_participant"
			item.EvidenceTier = "repeatable"
			item.Reason = "This candidate changes near-synchronously with other repeatable signals in the same controlled phase. It is part of a shared event cluster, but the signals are not assumed to represent the same physical input."
		case attribution.Classification == "event_specific_repeatable" && (evidence.repeatableStateMapping || evidence.repeatablePulse || evidence.repeatablePeriodic):
			item.Classification = "strong_action_associated_signal"
			item.EvidenceTier = "strong"
			item.Reason = "The candidate is repeatably associated with one controlled event, is stable in the saved baseline and negative-control exercises, and has an independently repeatable state or timing pattern. This is strong action-associated evidence, not proof of a direct switch input or sender module."
		case attribution.Classification == "event_specific_repeatable":
			item.Classification = "event_specific_signal_candidate"
			item.EvidenceTier = "repeatable"
			item.Reason = "The candidate responds selectively and repeatably to one controlled exercise. Additional state or timing evidence is needed before assigning a more specific behavioural role."
		case attribution.Classification == "multi_event_associated":
			item.Classification = "multi_event_or_shared_system_signal"
			item.EvidenceTier = "repeatable"
			item.Reason = "The candidate responds in multiple controlled exercises. It may represent shared system activity or a status signal used by several functions."
		case attribution.Classification == "event_associated_repeatable":
			item.Classification = "repeatable_event_associated_signal"
			item.EvidenceTier = "repeatable"
			item.Reason = "The candidate responds repeatedly during a controlled exercise, but the available negative-control coverage is not sufficient to call it event-specific."
		case evidence.singleSessionStateMapping:
			item.Classification = "single_session_state_candidate"
			item.EvidenceTier = "limited"
			item.Reason = "A complete state transition was observed in one independent session only. It remains a candidate until reproduced."
		case len(item.Protocols) > 0:
			item.Classification = "unresolved_signal_candidate"
			item.EvidenceTier = "limited"
			item.Reason = "The candidate has controlled observations, but the combined evidence does not yet support a repeatable behavioural role."
		default:
			item.Classification = "insufficient_evidence"
			item.EvidenceTier = "insufficient"
			item.Reason = "There is not enough compatible baseline and controlled-test evidence to assign a behavioural role."
		}
		if evidence.repeatableMultistate && item.Classification == "unresolved_signal_candidate" {
			item.Reason += " A repeatable multi-state encoding is present, but its physical meaning remains unassigned."
		}
		if evidence.repeatableRelationships > 0 && !laterRole && !synchronousRole && item.Classification != "background_confounded" {
			item.EvidenceFlags = append(item.EvidenceFlags, "temporal_relationships_present")
			sort.Strings(item.EvidenceFlags)
		}
		if len(item.Protocols) == 0 && len(evidence.protocols) > 0 {
			item.Protocols = make([]string, 0, len(evidence.protocols))
			for protocol := range evidence.protocols { item.Protocols = append(item.Protocols, protocol) }
			sort.Strings(item.Protocols)
		}
		if item.CANID == "" { item.CANID = fmt.Sprintf("candidate %d", id) }
		result = append(result, item)
	}
	sort.Slice(result, func(i,j int) bool {
		rank := func(tier string) int {
			switch tier { case "strong": return 0; case "repeatable": return 1; case "limited": return 2; case "conflicted": return 3; case "confounded": return 4; default: return 5 }
		}
		if rank(result[i].EvidenceTier) != rank(result[j].EvidenceTier) { return rank(result[i].EvidenceTier) < rank(result[j].EvidenceTier) }
		if result[i].SupportingSessions != result[j].SupportingSessions { return result[i].SupportingSessions > result[j].SupportingSessions }
		if strings.Compare(result[i].CANID,result[j].CANID) != 0 { return result[i].CANID < result[j].CANID }
		return result[i].StartBit < result[j].StartBit
	})
	return result
}
