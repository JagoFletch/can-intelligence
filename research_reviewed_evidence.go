package main

import (
 "context"
 "database/sql"
)

type localEvidenceLead struct {
 Signal string
 Priority int
 Finding string
 Source string
}

var reviewedEvidenceLeads = []localEvidenceLead{
 {"Engine coolant temperature",95,"PCM F405 returned 0x73 (75 C using standard PID scaling). HS 0x444 zero-based B5/B6 differ by 20; B6 minus 40 is a temperature hypothesis, not identity. Compare against independent coolant and oil references across warm-up and cooling.","2026-12-31-vehicle-sleep.md"},
 {"Engine RPM",94,"PCM F40C returned zero. Existing inferred gear uses HS 0x25C/0x22A/0x253. Inspect existing gear decoder and historical drive evidence before proposing additional fields; require independent RPM reference.","Transit_diagnostic_catalogue.csv"},
 {"Vehicle speed",93,"PCM, ABS and 0x7D0 F40D returned zero. Inspect existing gear decoder and GPS definitions, compare historical overlapping windows; zero alone is not identification.","Transit_diagnostic_catalogue.csv"},
 {"Headlight state",89,"Controlled accessory test: MS 0x1F1 zero-based B0 mask 0x80 set with dipped headlights and cleared on recovery; HS 0x494 B0 mask 0x80 inverse, B2 mask 0x08 direct. Distinguish actual lamp state, switch request and illumination.","2026-12-31-electrical-load.md"},
 {"Instrument illumination",88,"HS 0x350 B2-3 BE and MS 0x210 B6-7 BE (zero-based) tracked 986/986 baseline, 423/427 lights, 423/423 blower, 985/977 recovery. Both zero after ignition off. Validate independent dimmer reference; no percentage scaling established.","2026-12-31-electrical-load.md"},
 {"Engine oil temperature",86,"PCM F45C returned 0x79 (81 C standard scaling). Compare HS 0x444 B5/B6 (zero-based) with coolant and oil reference; paired +20 offset is not proof.","Transit_diagnostic_catalogue.csv"},
 {"GPS speed and heading",83,"MS 0x467 published CGEA GPS_Data_Nav_3 definition; inspect exact fields and applicability. Existing GPS fix and fault gates must be retained. No raw coordinates should be exported.","passive-gps-discovery.md"},
 {"GPS time",82,"MS 0x466 B0 >> 3 matched hour transition; verify date and minute fields against independent UTC. B5 constant is not SoC.","passive-gps-discovery.md"},
 {"Alternator voltage demand",81,"HS 0x494 zero-based B5 raw 0x80 ignition-on/crank and 0x85 running, then 0x80 shutdown. Hypothetical x0.1 V target, not measured voltage. Compare independent charging demand and ECU voltage.","2026-12-31-battery-crank.md"},
 {"Accelerator position",80,"PCM F449 and F44A both 0x28 (15.7% standard scaling); F411 throttle is not pedal position. Seek correlated passive fields with independent pedal observations.","Transit_diagnostic_catalogue.csv"},
 {"Exhaust temperature",79,"PCM F43C 0x063E and F43E 0x07AF (119.8 and 156.7 C standard scaling); F478 also returned data. Establish sensor identities and independent reference before DPF inference.","Transit_diagnostic_catalogue.csv"},
 {"Cabin blower state",78,"MS 0x0F1 B0/B6 mask 0x40 (zero-based) changed on blower; HS/MS 0x405 B7 and MS 0x320 B0-2 also correlated. Distinguish speed, switch and load effects.","2026-12-31-electrical-load.md"},
 {"Engine cranking state",77,"HS 0x494 zero-based B0 mask 0x02 set at crank, B1 mask 0x20 cleared. Need independent engine-state timestamps and repeat observations; not yet confirmed.","2026-12-31-battery-crank.md"},
 {"Battery state of charge",96,"FORScan BCMii EF5E reported 69, 68, 67 percent in recent diagnostic review; Pi transport not validated. Historical HS 0x444 B5 exceeds 100; reject direct SoC. Constant GPS fields and flag-like candidates are not SoC. Compare time-aligned references before promotion.","2026-12-31-vehicle-sleep.md"},
 {"Fuel level calibration",85,"PCM F42F raw 0x5C (36.1% standard scaling). Existing passive HS 0x264/MS 0x1EA raw sender needs matched reference times and refill evidence. Do not equate unaligned snapshots.","Transit_diagnostic_catalogue.csv"},
}

// Seed reviewed evidence locally, without promoting it into the decoder registry.
// Keep existing objective states and user priorities intact. These are hypotheses,
// not independent measurements or permission to transmit.
func initReviewedEvidence(db *sql.DB) error {
 tx,err:=db.Begin();if err!=nil{return err};defer tx.Rollback()
 if _,err=tx.Exec(`CREATE TABLE IF NOT EXISTS research_reviewed_evidence (
 signal TEXT PRIMARY KEY, finding TEXT NOT NULL, source TEXT NOT NULL
 )`);err!=nil{return err}
 for _,lead:=range reviewedEvidenceLeads{
  if _,err=tx.Exec("INSERT OR IGNORE INTO research_objectives(signal,goal,priority) VALUES(?,?,?)",lead.Signal,"Investigate locally reviewed evidence and establish independent passive validation.",lead.Priority);err!=nil{return err}
  if _,err=tx.Exec("INSERT OR IGNORE INTO research_opportunity_advice(objective_id,origin,baseline) SELECT id,'reviewed evidence',? FROM research_objectives WHERE signal=?",lead.Finding,lead.Signal);err!=nil{return err}
  if _,err=tx.Exec("INSERT OR IGNORE INTO research_reviewed_evidence(signal,finding,source) VALUES(?,?,?)",lead.Signal,lead.Finding,lead.Source);err!=nil{return err}
 }
 return tx.Commit()
}

func(r *researchService) reviewedEvidence(ctx context.Context,signal string)([]map[string]string,error){
 rows,err:=r.db.QueryContext(ctx,"SELECT finding,source FROM research_reviewed_evidence WHERE signal=?",signal)
 if err!=nil{return nil,err};defer rows.Close()
 out:=[]map[string]string{}
 for rows.Next(){var finding,source string;if err=rows.Scan(&finding,&source);err!=nil{return nil,err};out=append(out,map[string]string{"finding":finding,"source":"repository research record: "+source,"status":"unverified hypothesis"})}
 return out,rows.Err()
}
