package main

import (
 "bytes"
 "context"
 "encoding/json"
 "errors"
 "fmt"
 "os"
 "os/exec"
 "path/filepath"
 "time"
)

// The worker runs only inside a rootless Podman container. The image must be
// installed locally and pinned by image ID. No host directories are mounted.
// There is deliberately no fallback to executing Python on the host.
type researchSandbox struct { image string }

type boundedOutput struct { b bytes.Buffer; limit int }
func (w *boundedOutput) Write(p []byte)(int,error){
 if len(p)>w.limit-w.b.Len(){return 0,errors.New("analysis output limit exceeded")}
 return w.b.Write(p)
}

func (s researchSandbox) execute(parent context.Context, script string, input json.RawMessage)(json.RawMessage,error){
 if len(script)==0||len(script)>16384||len(input)>512*1024||!json.Valid(input){return nil,errors.New("invalid or oversized analysis input")}
 if len(s.image)!=71||s.image[:7]!="sha256:"{return nil,errors.New("sandbox requires a pinned local image ID")}
 for _,c:=range s.image[7:]{if !(c>='0'&&c<='9'||c>='a'&&c<='f'){return nil,errors.New("invalid image ID")}}
 if os.Geteuid()==0{return nil,errors.New("sandbox must run as an unprivileged user")}
 podman,err:=exec.LookPath("podman");if err!=nil{return nil,errors.New("rootless Podman unavailable")}
 ctx,cancel:=context.WithTimeout(parent,20*time.Second);defer cancel()
 // No script interpolation into shell commands. The fixed bootstrap reads
 // a JSON envelope, supplies input_data to Python, and captures its JSON stdout.
 payload,err:=json.Marshal(map[string]any{"script":script,"input":input});if err!=nil{return nil,err}
 dir,err:=os.MkdirTemp("","can-research-");if err!=nil{return nil,err};defer os.RemoveAll(dir)
 name:=filepath.Base(dir)
 bootstrap:="import json,sys; p=json.load(sys.stdin); exec(compile(p['script'],'<analysis>','exec'),{'input_data':p['input']})"
 args:=[]string{"run","--rm","--name",name,"--pull=never","--network=none","--read-only","--read-only-tmpfs=false","--tmpfs","/tmp:rw,noexec,nosuid,nodev,size=8m","--cap-drop=ALL","--security-opt=no-new-privileges","--pid=private","--ipc=private","--pids-limit=16","--memory=128m","--memory-swap=128m","--cpus=0.5","--ulimit=cpu=5:5","--ulimit=fsize=1048576:1048576","--user=65534:65534","--http-proxy=false","--log-driver=none","-i","--entrypoint=python3",s.image,"-I","-B","-c",bootstrap}
 cmd:=exec.CommandContext(ctx,podman,args...)
 cmd.Stdin=bytes.NewReader(payload)
 stdout,stderr:=&boundedOutput{limit:32768},&boundedOutput{limit:8192}
 cmd.Stdout=stdout;cmd.Stderr=stderr
 cmd.WaitDelay=2*time.Second
 // Explicit cleanup also covers timeout, cancellation and output overflow.
 defer func(){cleanup,c:=context.WithTimeout(context.Background(),5*time.Second);defer c();_ = exec.CommandContext(cleanup,podman,"rm","-f",name).Run()}()
 if err=cmd.Run();err!=nil{return nil,fmt.Errorf("isolated analysis failed: %w",err)}
 result:=bytes.TrimSpace(stdout.b.Bytes())
 if !json.Valid(result){return nil,errors.New("analysis must return one JSON value")}
 return append(json.RawMessage(nil),result...),nil
}
