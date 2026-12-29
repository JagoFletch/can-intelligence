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

func TestParkingIndividualCalibrationMigration(t *testing.T) {
 db,err:=sql.Open("sqlite3",":memory:");if err!=nil{t.Fatal(err)};defer db.Close();db.SetMaxOpenConns(1)
 if _,err=db.Exec("CREATE TABLE parking_calibration_samples(id INTEGER PRIMARY KEY,raw INTEGER NOT NULL,cm REAL,sampled_at TEXT NOT NULL); CREATE TABLE parking_calibration_curve(id INTEGER PRIMARY KEY,knots TEXT NOT NULL,saved_at TEXT NOT NULL); INSERT INTO parking_calibration_samples VALUES(7,15,70,'old'); INSERT INTO parking_calibration_curve VALUES(1,'[]','old')");err!=nil{t.Fatal(err)}
 if err=initParkingCalibration(db);err!=nil{t.Fatal(err)}
 if err=initParkingCalibration(db);err!=nil{t.Fatal(err)}
 old,err:=parkingPoints(db,3);if err!=nil||len(old)!=1||old[0].ID!=7{t.Fatalf("legacy data lost: %v %v",old,err)}
 other,err:=parkingPoints(db,0);if err!=nil||len(other)!=0{t.Fatalf("sensor contamination: %v %v",other,err)}
 if _,err=db.Exec("INSERT INTO parking_calibration_samples(sensor,raw,sampled_at) VALUES(0,10,'new')");err!=nil{t.Fatal(err)}
 other,err=parkingPoints(db,0);if err!=nil||len(other)!=1||other[0].Raw!=10{t.Fatalf("sensor isolation: %v %v",other,err)}
 var n int;if err=db.QueryRow("SELECT COUNT(*) FROM parking_sensor_curves WHERE sensor=3 AND saved_at='old'").Scan(&n);err!=nil||n!=1{t.Fatalf("legacy curve lost: %d %v",n,err)}
}
