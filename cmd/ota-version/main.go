package main

import (
 "debug/buildinfo"
 "fmt"
 "os"
 "regexp"
)
func main(){
 if len(os.Args)!=2{os.Exit(1)}
 info,err:=buildinfo.ReadFile(os.Args[1]);if err!=nil{os.Exit(1)}
 if info.GoVersion==""||info.Main.Path!="can-intelligence" && info.Path!="can-intelligence"{os.Exit(1)}
 revision:="";clean:=false
 for _,s:=range info.Settings{if s.Key=="vcs.revision"{revision=s.Value};if s.Key=="vcs.modified"{clean=s.Value=="false"}}
 if !clean||!regexp.MustCompile("^[a-f0-9]{40}$").MatchString(revision){os.Exit(1)}
 fmt.Println(revision)
}
