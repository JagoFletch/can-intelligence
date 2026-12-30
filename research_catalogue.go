package main

import (
 "context"
 "database/sql"
 "encoding/json"
 "errors"
 "math"
 "strings"
)

type catalogueModule struct {
 Family string `json:"family"`
 Hardware string `json:"hardware"`
 Strategy string `json:"strategy"`
 Calibration string `json:"calibration"`
 Firmware string `json:"firmware"`
}
type catalogueVehicle struct {
 Make string `json:"make"`
 Platform string `json:"platform"`
 Year int `json:"year"`
 Market string `json:"market"`
 Engine string `json:"engine"`
 Transmission string `json:"transmission"`
}
type catalogueSignal struct {
 Version int `json:"version"`
 ID string `json:"id"`
 Name string `json:"name"`
 Vehicle catalogueVehicle `json:"vehicle"`
 Module *catalogueModule `json:"module,omitempty"`
 Attribution string `json:"attribution"`
 Network string `json:"network"`
 Bitrate int `json:"bitrate"`
 CANID int64 `json:"can_id"`
 Extended bool `json:"extended"`
 DLC int `json:"dlc"`
 StartBit int `json:"start_bit"`
 BitLength int `json:"bit_length"`
 ByteOrder string `json:"byte_order"`
 Signed bool `json:"signed"`
 Scale float64 `json:"scale"`
 Offset float64 `json:"offset"`
 Unit string `json:"unit"`
}
func (s catalogueSignal) validate()error{
 if s.Version!=1||strings.TrimSpace(s.ID)==""||len(s.ID)>100||strings.TrimSpace(s.Name)==""||len(s.Name)>100{return errors.New("invalid catalogue identity")}
 if s.Vehicle.Make==""||s.Vehicle.Platform==""||s.Vehicle.Year<1900||s.Vehicle.Year>2100{return errors.New("invalid vehicle profile")}
 if s.Network==""||s.Bitrate<=0||s.CANID<0||s.CANID>0x1fffffff||(!s.Extended&&s.CANID>0x7ff){return errors.New("invalid network or CAN identifier")}
 if s.DLC<1||s.DLC>8||s.StartBit<0||s.StartBit>=s.DLC*8||s.BitLength<1||s.BitLength>s.DLC*8-s.StartBit||s.ByteOrder!="little_endian"{return errors.New("unsupported decoder or invalid field bounds")}
 if s.Scale==0||math.IsNaN(s.Scale)||math.IsInf(s.Scale,0)||math.IsNaN(s.Offset)||math.IsInf(s.Offset,0){return errors.New("invalid scaling")}
 if s.Attribution!="unknown"&&s.Attribution!="verified"{return errors.New("invalid module attribution")}
 if s.Attribution=="verified"&&(s.Module==nil||s.Module.Family==""||s.Module.Hardware==""){return errors.New("missing module identity")}
 return nil
}
func (s catalogueSignal) exactMatch(v catalogueVehicle,m *catalogueModule)bool{
 // Missing compatibility information never constitutes an exact match.
 if s.validate()!=nil||v.Market==""||v.Engine==""||v.Transmission==""||s.Vehicle!=v{return false}
 return s.Attribution=="verified"&&m!=nil&&s.Module!=nil&&m.Hardware!=""&&m.Strategy!=""&&m.Calibration!=""&&m.Firmware!=""&&*s.Module==*m
}
func initResearchCatalogue(db *sql.DB)error{
 _,err:=db.Exec(`CREATE TABLE IF NOT EXISTS research_module_inventory(
 id TEXT PRIMARY KEY, identity_json TEXT NOT NULL, source TEXT NOT NULL);
 CREATE TABLE IF NOT EXISTS research_catalogue(
 id TEXT PRIMARY KEY, definition_json TEXT NOT NULL, source TEXT NOT NULL,
 status TEXT NOT NULL CHECK(status IN ('candidate','validated','disputed')));
 `)
 return err
}
// Imported definitions are always candidates. Matching is not validation.
func(r *researchService) importCatalogueCandidate(ctx context.Context,s catalogueSignal,source string)error{
 if err:=s.validate();err!=nil{return err}
 if source==""||len(source)>300{return errors.New("invalid provenance")}
 b,err:=json.Marshal(s);if err!=nil{return err}
 _,err=r.db.ExecContext(ctx,"INSERT INTO research_catalogue(id,definition_json,source,status) VALUES(?,?,?,'candidate')",s.ID,string(b),source)
 return err
}
type researchReference struct {
 Name string `json:"name"`
 Interface string `json:"interface"`
 CANID int64 `json:"can_id"`
 Extended bool `json:"extended"`
 StartBit int `json:"start_bit"`
 BitLength int `json:"bit_length"`
 ByteOrder string `json:"byte_order"`
 Signed bool `json:"signed"`
 Scale float64 `json:"scale"`
 Offset float64 `json:"offset"`
 Unit string `json:"unit"`
}
func(r *researchService) existingReferences(ctx context.Context)([]researchReference,error){
 refs:=make([]researchReference,0,40)
 rows,err:=r.source.QueryContext(ctx,`SELECT d.name,n.interface,d.can_id,d.is_extended,d.start_bit,d.bit_length,d.byte_order,d.signed,d.scale,d.offset,d.unit
 FROM manual_field_discoveries d JOIN networks n ON n.id=d.network_id
 WHERE d.status='confirmed' AND n.interface IN ('can0','can1') ORDER BY d.id LIMIT 40`)
 if err!=nil{return nil,err};defer rows.Close()
 for rows.Next(){var v researchReference
 if err:=rows.Scan(&v.Name,&v.Interface,&v.CANID,&v.Extended,&v.StartBit,&v.BitLength,&v.ByteOrder,&v.Signed,&v.Scale,&v.Offset,&v.Unit);err!=nil{return nil,err}
 refs=append(refs,v)}
 return refs,rows.Err()
}
