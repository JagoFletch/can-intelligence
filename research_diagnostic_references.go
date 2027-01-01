package main

import (
 "context"
 "crypto/sha256"
 "database/sql"
 _ "embed"
 "encoding/csv"
 "encoding/hex"
 "fmt"
 "io"
 "strconv"
 "strings"
)

//go:embed docs/research/Transit_diagnostic_catalogue.csv
var historicalDiagnosticCSV string

type diagnosticReference struct{
 ID string `json:"id"`
 Signal string `json:"signal"`
 Channel string `json:"channel"`
 Bus string `json:"bus"`
 RequestID string `json:"request_id"`
 DID string `json:"did"`
 Value float64 `json:"value"`
 Unit string `json:"unit"`
 Source string `json:"source"`
 Transaction int `json:"transaction,omitempty"`
 Date string `json:"date"`
 Alignment string `json:"alignment"`
 Interpretation string `json:"interpretation"`
}
type diagnosticPID struct{ Signal,Channel,Unit string; Bytes int; Scale,Offset float64 }
var diagnosticPIDs=map[string]diagnosticPID{
 "F404":{"Engine load","Calculated load","%",1,100.0/255,0},
 "F405":{"Engine coolant temperature","Coolant","°C",1,1,-40},
 "F40B":{"Intake manifold pressure","Absolute pressure","kPa",1,1,0},
 "F40C":{"Engine RPM","Engine speed","rpm",2,0.25,0},
 "F40D":{"Vehicle speed","Vehicle speed","km/h",1,1,0},
 "F40F":{"Intake air temperature","Intake air","°C",1,1,-40},
 "F410":{"Mass airflow","MAF","g/s",2,0.01,0},
 "F411":{"Throttle position","Absolute throttle","%",1,100.0/255,0},
 "F41F":{"Engine running time","Time since engine start","s",2,1,0},
 "F423":{"Fuel rail pressure","Gauge pressure","kPa",2,10,0},
 "F42C":{"Commanded EGR","Commanded EGR","%",1,100.0/255,0},
 "F42F":{"Fuel level calibration","Reported fuel level","%",1,100.0/255,0},
 "F431":{"Distance since DTC clear","Distance","km",2,1,0},
 "F433":{"Barometric pressure","Absolute pressure","kPa",1,1,0},
 "F43C":{"Exhaust temperature","Catalyst temperature B1S1","°C",2,0.1,-40},
 "F43E":{"Exhaust temperature","Catalyst temperature B1S2","°C",2,0.1,-40},
 "F442":{"Battery voltage","PCM control module voltage","V",2,0.001,0},
 "F446":{"Outside temperature","Ambient air temperature","°C",1,1,-40},
 "F449":{"Accelerator position","Pedal position D","%",1,100.0/255,0},
 "F44A":{"Accelerator position","Pedal position E","%",1,100.0/255,0},
 "F45C":{"Engine oil temperature","Oil temperature","°C",1,1,-40},
}
func decodeDiagnosticReferences(input string)([]diagnosticReference,error){
 reader:=csv.NewReader(strings.NewReader(input))
 header,err:=reader.Read();if err!=nil{return nil,err}
 if strings.Join(header,",")!="Transaction,Bus,Request CAN ID,DID,UDS request,Adapter response,Status"{return nil,fmt.Errorf("unexpected diagnostic catalogue schema")}
 out:=[]diagnosticReference{}
 for{
  row,e:=reader.Read();if e==io.EOF{break};if e!=nil{return nil,e}
  if len(row)!=7||row[6]!="positive"||row[1]!="HS"{continue}
  def,ok:=diagnosticPIDs[row[3]];if !ok{continue}
  // Restrict to observed PCM/ABS/0x7D0 speed replies and PCM other PIDs.
  if row[2]!="7E0"&&(row[3]!="F40D"||(row[2]!="760"&&row[2]!="7D0")){continue}
  if row[4]!="22"+row[3]||!strings.HasPrefix(row[5],"62"+row[3]){continue}
  raw,e:=hex.DecodeString(row[5][6:]);if e!=nil||len(raw)!=def.Bytes{continue}
  number:=uint64(0);for _,b:=range raw{number=number<<8|uint64(b)}
  transaction,e:=strconv.Atoi(row[0]);if e!=nil||transaction<=0{continue}
  out=append(out,diagnosticReference{
   ID:fmt.Sprintf("forscan-20261223-%d-%s-%s",transaction,row[2],row[3]),
   Signal:def.Signal,Channel:def.Channel,Bus:row[1],RequestID:row[2],DID:row[3],
   Value:float64(number)*def.Scale+def.Offset,Unit:def.Unit,
   Source:"Transit_diagnostic_catalogue.csv (23 December 2026 USB capture)",
   Transaction:transaction,Date:"2026-12-23",Alignment:"unaligned",
   Interpretation:"Positive diagnostic reply; conventional OBD PID scaling. Response CAN header and exact sample timestamp not established.",
  })
 }
 return out,nil
}
func initDiagnosticReferences(db *sql.DB)error{
 refs,err:=decodeDiagnosticReferences(historicalDiagnosticCSV);if err!=nil{return err}
 // These are operator-reported FORScan displays from later review, not raw
 // UDS payloads. No invented timestamps or inferred response headers.
 for i,v:=range []float64{69,68,67}{refs=append(refs,diagnosticReference{
  ID:fmt.Sprintf("forscan-review-soc-%d",i+1),Signal:"Battery state of charge",
  Channel:"BCMii displayed SoC",Bus:"HS",RequestID:"726",DID:"EF5E",
  Value:v,Unit:"%",Source:"Later FORScan session, reported observations",
  Date:"",Alignment:"unaligned",Interpretation:"Reported display value; original raw response and sample timestamp not independently verified here.",
 })}
 tx,err:=db.Begin();if err!=nil{return err};defer tx.Rollback()
 if _,err=tx.Exec(`CREATE TABLE IF NOT EXISTS research_diagnostic_references(
 id TEXT PRIMARY KEY, signal TEXT NOT NULL, channel TEXT NOT NULL,
 bus TEXT NOT NULL, request_id TEXT NOT NULL,did TEXT NOT NULL,
 value REAL NOT NULL,unit TEXT NOT NULL,source TEXT NOT NULL,transaction_no INTEGER NOT NULL,
 capture_date TEXT NOT NULL,alignment TEXT NOT NULL CHECK(alignment IN ('unaligned')),
 interpretation TEXT NOT NULL,source_digest TEXT NOT NULL);
 CREATE INDEX IF NOT EXISTS research_diagnostic_reference_signal ON research_diagnostic_references(signal);`);err!=nil{return err}
 digest:=fmt.Sprintf("%x",sha256.Sum256([]byte(historicalDiagnosticCSV)))
 for _,r:=range refs{
  d:=digest;if r.Transaction==0{d=""}
  if _,err=tx.Exec(`INSERT OR IGNORE INTO research_diagnostic_references
 VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?)`,r.ID,r.Signal,r.Channel,r.Bus,r.RequestID,r.DID,r.Value,r.Unit,r.Source,r.Transaction,r.Date,r.Alignment,r.Interpretation,d);err!=nil{return err}
 }
 return tx.Commit()
}
func(r *researchService) diagnosticReferences(ctx context.Context,signal string)([]diagnosticReference,error){
 // Reference data stays local. Only the already-reviewed lead summaries are
 // supplied to external providers, pending explicit reference-sharing consent.
 rows,err:=r.db.QueryContext(ctx,`SELECT id,signal,channel,bus,request_id,did,value,unit,source,transaction_no,capture_date,alignment,interpretation FROM research_diagnostic_references WHERE (?='' OR signal=?) ORDER BY signal,channel,transaction_no,id LIMIT 128`,signal,signal)
 if err!=nil{return nil,err};defer rows.Close()
 out:=[]diagnosticReference{}
 for rows.Next(){var v diagnosticReference;if err=rows.Scan(&v.ID,&v.Signal,&v.Channel,&v.Bus,&v.RequestID,&v.DID,&v.Value,&v.Unit,&v.Source,&v.Transaction,&v.Date,&v.Alignment,&v.Interpretation);err!=nil{return nil,err};out=append(out,v)}
 return out,rows.Err()
}
