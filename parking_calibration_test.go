package main

import (
 "database/sql"
 "testing"
)

func TestParkingCalibrationFit(t *testing.T) {
 point:=func(raw int,cm float64)parkingPoint{return parkingPoint{Raw:raw,CM:&cm}}
 samples:=[]parkingPoint{point(5,120),point(15,70),point(15,80),point(25,35),point(31,10)}
 knots,err:=fitParkingCurve(samples)
 if err!=nil||len(knots)!=3||knots[1].CM!=75{t.Fatalf("fit: %v %v",knots,err)}
 if _,err=fitParkingCurve(samples[:2]);err==nil{t.Fatal("insufficient samples accepted")}
 if _,err=fitParkingCurve([]parkingPoint{point(5,50),point(15,80),point(25,35)});err==nil{t.Fatal("contradictory samples accepted")}
}

func TestParkingCalibrationPersistence(t *testing.T) {
 db,err:=sql.Open("sqlite3",":memory:")
 if err!=nil{t.Fatal(err)}
 defer db.Close()
 db.SetMaxOpenConns(1)
 if err=initParkingCalibration(db);err!=nil{t.Fatal(err)}
 if _,err=db.Exec("INSERT INTO parking_calibration_samples(raw,sampled_at) VALUES(15,'test')");err!=nil{t.Fatal(err)}
 p,err:=parkingPoints(db)
 if err!=nil||len(p)!=1||p[0].CM!=nil{t.Fatalf("pending snapshot: %v %v",p,err)}
 if _,err=db.Exec("UPDATE parking_calibration_samples SET cm=70 WHERE id=?",p[0].ID);err!=nil{t.Fatal(err)}
 p,err=parkingPoints(db)
 if err!=nil||len(p)!=1||p[0].CM==nil||*p[0].CM!=70{t.Fatalf("measurement: %v %v",p,err)}
}
