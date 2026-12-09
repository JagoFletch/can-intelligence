package main

import (
	"fmt"
	"sort"
	"strings"
)

type signalGroupMember struct {
	CandidateID int64 `json:"candidate_id"`
	CANID string `json:"can_id"`
	Format string `json:"format"`
	StartBit int `json:"start_bit"`
	BitLength int `json:"bit_length"`
	TemporalRole string `json:"temporal_role"`
	EarlierLinks int `json:"earlier_links"`
	LaterLinks int `json:"later_links"`
	SynchronousLinks int `json:"synchronous_links"`
}

type signalGroup struct {
	ID string `json:"id"`
	PhaseKey string `json:"phase_key"`
	Members []signalGroupMember `json:"members"`
	CANIDs []string `json:"can_ids"`
	RelationshipCount int `json:"relationship_count"`
	SupportingSessions int `json:"supporting_sessions"`
	Reason string `json:"reason"`
}

type signalGroupEdge struct {
	a int64
	b int64
	sessions map[int64]struct{}
}

func intersectSessionSets(current map[int64]struct{}, next map[int64]struct{}) map[int64]struct{} {
	if current==nil {
		result:=make(map[int64]struct{},len(next))
		for id:=range next { result[id]=struct{}{} }
		return result
	}
	for id:=range current { if _,ok:=next[id];!ok { delete(current,id) } }
	return current
}

// discoverSignalGroups clusters three or more candidate signals connected by
// repeatable relationships from the same controlled phase. Every edge in a
// cluster must share at least two independent supporting sessions.
func discoverSignalGroups(relationships []signalRelationship) []signalGroup {
	byPhase:=make(map[string][]signalRelationship)
	for _,relationship:=range relationships {
		if relationship.EvidenceStatus!="repeatable" || relationship.SupportingSessions<2 ||
			len(relationship.SupportingSessionIDs)<2 || relationship.CandidateAID==relationship.CandidateBID {
			continue
		}
		byPhase[relationship.PhaseKey]=append(byPhase[relationship.PhaseKey],relationship)
	}

	groups:=make([]signalGroup,0)
	phaseKeys:=make([]string,0,len(byPhase))
	for phase:=range byPhase { phaseKeys=append(phaseKeys,phase) }
	sort.Strings(phaseKeys)
	for _,phase:=range phaseKeys {
		edges:=byPhase[phase]
		adjacency:=make(map[int64]map[int64]bool)
		members:=make(map[int64]signalGroupMember)
		for _,edge:=range edges {
			if adjacency[edge.CandidateAID]==nil { adjacency[edge.CandidateAID]=make(map[int64]bool) }
			if adjacency[edge.CandidateBID]==nil { adjacency[edge.CandidateBID]=make(map[int64]bool) }
			adjacency[edge.CandidateAID][edge.CandidateBID]=true
			adjacency[edge.CandidateBID][edge.CandidateAID]=true
			members[edge.CandidateAID]=signalGroupMember{CandidateID:edge.CandidateAID,CANID:edge.CANIDA,Format:edge.FormatA,StartBit:edge.StartBitA,BitLength:edge.BitLengthA}
			members[edge.CandidateBID]=signalGroupMember{CandidateID:edge.CandidateBID,CANID:edge.CANIDB,Format:edge.FormatB,StartBit:edge.StartBitB,BitLength:edge.BitLengthB}
		}
		visited:=make(map[int64]bool)
		starts:=make([]int64,0,len(adjacency))
		for id:=range adjacency { starts=append(starts,id) }
		sort.Slice(starts,func(i,j int)bool{return starts[i]<starts[j]})
		for _,start:=range starts {
			if visited[start] { continue }
			queue:=[]int64{start}
			visited[start]=true
			component:=make(map[int64]bool)
			for len(queue)>0 {
				id:=queue[0];queue=queue[1:]
				component[id]=true
				for neighbour:=range adjacency[id] {
					if !visited[neighbour] { visited[neighbour]=true;queue=append(queue,neighbour) }
				}
			}
			if len(component)<3 { continue }

			componentEdges:=make([]signalRelationship,0)
			commonSessions:=map[int64]struct{}(nil)
			for _,edge:=range edges {
				if component[edge.CandidateAID]&&component[edge.CandidateBID] {
					componentEdges=append(componentEdges,edge)
					next:=make(map[int64]struct{},len(edge.SupportingSessionIDs))
					for _,id:=range edge.SupportingSessionIDs { next[id]=struct{}{} }
					commonSessions=intersectSessionSets(commonSessions,next)
				}
			}
			if len(componentEdges)<2 || len(commonSessions)<2 { continue }

			memberIDs:=make([]int64,0,len(component))
			for id:=range component { memberIDs=append(memberIDs,id) }
			sort.Slice(memberIDs,func(i,j int)bool{return memberIDs[i]<memberIDs[j]})
			groupMembers:=make([]signalGroupMember,0,len(memberIDs))
			canSet:=make(map[string]struct{})
			idParts:=make([]string,0,len(memberIDs))
            roles:=make(map[int64]*signalGroupMember)
            for _,id:=range memberIDs {
                member:=members[id]
                copy:=member
                roles[id]=&copy
                canSet[member.CANID]=struct{}{}
                idParts=append(idParts,fmt.Sprint(id))
            }
            for _,edge:=range componentEdges {
                a,b:=roles[edge.CandidateAID],roles[edge.CandidateBID]
                switch edge.Relationship {
                case "a_precedes_b":
                    a.EarlierLinks++
                    b.LaterLinks++
                case "b_precedes_a":
                    b.EarlierLinks++
                    a.LaterLinks++
                case "synchronous":
                    a.SynchronousLinks++
                    b.SynchronousLinks++
                }
            }
            for _,id:=range memberIDs {
                member:=*roles[id]
                switch {
                case member.EarlierLinks>0 && member.LaterLinks==0 && member.SynchronousLinks==0:
                    member.TemporalRole="Earlier-changing signal"
                case member.LaterLinks>0 && member.EarlierLinks==0 && member.SynchronousLinks==0:
                    member.TemporalRole="Later-changing signal"
                case member.SynchronousLinks>0 && member.EarlierLinks==0 && member.LaterLinks==0:
                    member.TemporalRole="Near-synchronous participant"
                default:
                    member.TemporalRole="Mixed timing"
                }
                groupMembers=append(groupMembers,member)
            }
			canIDs:=make([]string,0,len(canSet))
			for id:=range canSet { canIDs=append(canIDs,id) }
			sort.Strings(canIDs)
			groups=append(groups,signalGroup{
				ID:phase+":"+strings.Join(idParts,"-"),PhaseKey:phase,
				Members:groupMembers,CANIDs:canIDs,RelationshipCount:len(componentEdges),
				SupportingSessions:len(commonSessions),
				Reason:"These signals are connected by repeatable cross-message transition relationships in the same controlled test phase, with at least two independent sessions supporting every link. This is an event-related signal group, not a confirmed vehicle function.",
			})
		}
	}
	sort.Slice(groups,func(i,j int)bool{
		if groups[i].SupportingSessions==groups[j].SupportingSessions { return len(groups[i].Members)>len(groups[j].Members) }
		return groups[i].SupportingSessions>groups[j].SupportingSessions
	})
	return groups
}
