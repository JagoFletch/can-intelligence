package main
import("context";"database/sql";"errors";"os";"os/exec";"strings")
type researchPythonStatus struct{
 State string `json:"state"`
 Detail string `json:"detail"`
 Queued int `json:"queued"`
 Eligible int `json:"eligible"`
 Completed int `json:"completed"`
 Failed int `json:"failed"`
}
func researchScriptCategory(state string,attempted bool,err error)string{
 if state=="completed"{return "Analysis completed"}
 if state=="interrupted"{return "Analysis interrupted to protect vehicle services"}
 if err!=nil&&strings.Contains(err.Error(),"no usable evidence"){return "No matching recorded samples"}
 if !attempted{return "Could not prepare recorded evidence"}
 if err!=nil{
 switch err.Error(){
 case "rootless Podman unavailable":return "Podman is unavailable"
 case "sandbox requires a pinned local image ID","invalid image ID":return "Python image configuration is invalid"
 case "sandbox must run as an unprivileged user":return "Python sandbox requires an unprivileged user"
 case "analysis must return one JSON value":return "Script did not return valid JSON"
 }}
 return "Isolated Python execution failed; check sandbox setup"
}
// Caller holds r.mu. This is a lightweight configuration and queue check,
// not a container launch or a model inference request.
func(r *researchService) pythonStatus(ctx context.Context)(researchPythonStatus,error){
 var s researchPythonStatus
 err:=r.db.QueryRowContext(ctx,`SELECT COALESCE(SUM(state='queued'),0),COALESCE(SUM(state='completed'),0),COALESCE(SUM(state='failed'),0) FROM research_objective_scripts`).Scan(&s.Queued,&s.Completed,&s.Failed)
 if err!=nil{return s,err}
 err=r.db.QueryRowContext(ctx,`SELECT COUNT(*) FROM research_objective_scripts s JOIN research_objectives o ON o.id=s.objective_id JOIN research_objective_hypotheses h ON h.id=s.hypothesis_id AND h.objective_id=o.id WHERE s.state='queued' AND o.state IN ('queued','researching','testing') AND h.state='candidate'`).Scan(&s.Eligible)
 if err!=nil{return s,err}
 image:=os.Getenv("CAN_RESEARCH_IMAGE")
 switch{
 case r.activityKind=="script":s.State="Running";s.Detail="Analysing recorded samples in an isolated Python container."
 case image=="":s.State="Not configured";s.Detail="A local isolated Python image has not been configured."
 case len(image)!=71||!strings.HasPrefix(image,"sha256:"):s.State="Configuration issue";s.Detail="The Python image must be pinned to its local image ID."
 case os.Geteuid()==0:s.State="Configuration issue";s.Detail="Python analysis must run as an unprivileged user."
 default:
 if _,e:=exec.LookPath("podman");e!=nil{s.State="Unavailable";s.Detail="The Podman executable could not be found.";break}
 if !r.enabled{s.State="Paused";s.Detail="Automatic research is switched off.";break}
 if r.protection!=""{s.State="Paused";s.Detail="Waiting for healthy system resources.";break}
 if s.Eligible>0{s.State="Queued";s.Detail="Waiting for an available research slot.";break}
 var latest string
 e:=r.db.QueryRowContext(ctx,"SELECT category FROM research_script_diagnostics ORDER BY script_id DESC LIMIT 1").Scan(&latest)
 if e!=nil&&!errors.Is(e,sql.ErrNoRows){return s,e}
 if strings.Contains(latest,"failed")||strings.Contains(latest,"unavailable")||strings.Contains(latest,"invalid"){s.State="Last attempt failed";s.Detail=latest;break}
 s.State="Awaiting work";s.Detail="No eligible Python analysis queued. Built-in local analysis and cloud AI remain available."
 if s.Queued>0{s.Detail="Queued scripts belong to deferred or no longer active hypotheses."}
 }
 return s,nil
}
