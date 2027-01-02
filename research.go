package main

import (
 "context"
 "database/sql"
 "encoding/json"
 "errors"
 "io"
 "log"
 "net/http"
 "os"
 "strings"
 "sync"
 "time"
)

// Research has its own database. Capture writes and schema are unchanged.
type researchService struct {
 cycleCancel context.CancelFunc
 db *sql.DB
 source *sql.DB
 mu sync.Mutex
 cancel context.CancelFunc
 enabled bool
 state string
 protection string
 schedulerReason string
 currentOperation string
 currentObjective int64
 activityKind string
 activityStart int64
}

type researchStatus struct {
 SchedulerReason string `json:"scheduler_reason,omitempty"`
 CurrentOperation string `json:"current_operation,omitempty"`
 CurrentObjective int64 `json:"current_objective,omitempty"`
 HistoricalComparison historicalComparison `json:"historical_comparison"`
 HypothesisAssessments []hypothesisAssessment `json:"hypothesis_assessments"`
 AlignedReferences []alignedDiagnosticSeries `json:"aligned_references"`
 DiagnosticReferences []diagnosticReference `json:"diagnostic_references"`
 EvidenceLibrary []evidenceFileStatus `json:"evidence_library"`
 Enabled bool `json:"enabled"`
 State string `json:"state"`
 Watermark int64 `json:"watermark"`
 Batches int64 `json:"batches"`
 Frames int64 `json:"frames"`
 LLMActive bool `json:"llm_active"`
 LocalLLMActive bool `json:"local_llm_active"`
 ScriptActive bool `json:"script_active"`
 ActivityHistory researchActivityHistory `json:"activity_history"`
 LLMConfigured bool `json:"llm_configured"`
 ProviderSettings researchProviderSettings `json:"provider_settings"`
 ProviderCards []researchPoolCard `json:"provider_cards"`
 ProviderHealth []researchProviderHealth `json:"provider_health"`
 Usage researchUsageStatus `json:"usage"`
 LLMActivity string `json:"llm_activity"`
 LastPlanState string `json:"last_plan_state"`
 RequestsToday int `json:"requests_today"`
 MaxExecutions int64 `json:"max_executions"`
 Experiments []researchExperiment `json:"experiments"`
 ActiveRun *researchRun `json:"active_run"`
 ServerTime int64 `json:"server_time"`
 ProtectionReason string `json:"protection_reason,omitempty"`
 SelectedObjective int64 `json:"selected_objective"`
 History []objectiveHistoryItem `json:"history"`
 Objectives []investigationObjective `json:"objectives"`
 Observations []objectiveObservation `json:"observations"`
 ScriptReviews []scriptReview `json:"script_reviews"`
 ValidationCandidates []researchValidationCandidate `json:"validation_candidates"`
 RegisteredDecoders []validatedResearchDecoder `json:"registered_decoders"`
}

func openResearch(path string, source *sql.DB) (*researchService,error) {
 db,err:=sql.Open("sqlite3",path+"?_journal_mode=WAL&_busy_timeout=2000")
 if err!=nil{return nil,err}
 db.SetMaxOpenConns(1)
 r:=&researchService{db:db,source:source,state:"disabled"}
 _,err=db.Exec(`
 CREATE TABLE IF NOT EXISTS research_settings (
 id INTEGER PRIMARY KEY CHECK(id=1), enabled INTEGER NOT NULL DEFAULT 0,
 watermark INTEGER NOT NULL DEFAULT 0);
 INSERT OR IGNORE INTO research_settings(id) VALUES(1);
 CREATE TABLE IF NOT EXISTS research_batches (
 id INTEGER PRIMARY KEY, first_frame INTEGER NOT NULL, last_frame INTEGER NOT NULL UNIQUE,
 physical_frames INTEGER NOT NULL, summary TEXT NOT NULL, created_at TEXT NOT NULL);
 `)
 if err==nil{_,err=db.Exec("CREATE TABLE IF NOT EXISTS research_execution_policy (id INTEGER PRIMARY KEY CHECK(id=1), max_executions INTEGER NOT NULL CHECK(max_executions>=0)); INSERT OR IGNORE INTO research_execution_policy VALUES(1,3)")}
 if err==nil{err=initResearchJobs(db)}
 if err==nil{err=initResearchPlanner(db)}
 if err==nil{err=initResearchCatalogue(db)}
 if err==nil{err=initResearchKnowledge(db)}
 if err==nil{err=initResearchFeedback(db)}
 if err==nil{err=initResearchCandidates(db)}
 if err==nil{err=initResearchRuns(db)}
 if err==nil{err=initExperimentEvidence(db)}
 if err==nil{err=initResearchObjectives(db)}
 if err==nil{err=initLocalResearchTesting(db)}
 if err==nil{err=initResearchObservations(db)}
 if err==nil{err=initObjectiveScripts(db)}
 if err==nil{err=initScriptReviews(db)}
 if err==nil{err=initObjectiveExperiments(db)}
 if err==nil{err=initResearchValidation(db)}
 if err==nil{err=initResearchRegistry(db)}
 if err==nil{err=initResearchSelection(db)}
 if err==nil{err=initResearchActivity(db)}
 if err==nil{err=initResearchOpportunities(db)}
 if err==nil{err=initReviewedEvidence(db)}
 if err==nil{err=initEvidenceLibrary(db)}
 if err==nil{err=initDiagnosticReferences(db)}
 if err==nil{err=initAlignedReferences(db)}
 if err==nil{err=initHypothesisAssessment(db)}
 if err==nil{err=initHistoricalComparison(db)}
 if err==nil{err=initResearchProviders(db)}
 if err==nil{err=initResearchUsage(db)}
 if err==nil{err=initResearchNotifications(db)}
 if err==nil{err=initResearchExchange(db)}
 if err==nil{err=db.QueryRow("SELECT enabled FROM research_settings WHERE id=1").Scan(&r.enabled)}
 if err!=nil{db.Close();return nil,err}
 if r.enabled{r.state="gathering"}
 return r,nil
}

func (r *researchService) setEnabled(ctx context.Context, enabled bool) error {
 r.mu.Lock();defer r.mu.Unlock()
 if _,err:=r.db.ExecContext(ctx,"UPDATE research_settings SET enabled=? WHERE id=1",enabled);err!=nil{return err}
 r.enabled=enabled
 if !enabled {_,_=r.db.ExecContext(ctx,"UPDATE research_runs SET stage='cancelled' WHERE stage IN ('prepare','baseline','action','settle')");if r.cancel!=nil{r.cancel()};if r.cycleCancel!=nil{r.cycleCancel()};r.state="disabled"} else if r.state=="disabled"{r.state="gathering"}
 return nil
}

func (r *researchService) status(ctx context.Context)(researchStatus,error){
 r.mu.Lock();defer r.mu.Unlock()
 s:=researchStatus{SchedulerReason:r.schedulerReason,CurrentOperation:r.currentOperation,CurrentObjective:r.currentObjective,Enabled:r.enabled,State:r.state,ServerTime:time.Now().Unix(),ProtectionReason:r.protection}
 err:=r.db.QueryRowContext(ctx,`SELECT watermark,(SELECT max_executions FROM research_execution_policy WHERE id=1),(SELECT COUNT(*) FROM research_batches),(SELECT COALESCE(SUM(physical_frames),0) FROM research_batches) FROM research_settings WHERE id=1`).Scan(&s.Watermark,&s.MaxExecutions,&s.Batches,&s.Frames)
 if err!=nil{return s,err}
 s.HistoricalComparison,err=r.historicalComparison(ctx);if err!=nil{return s,err}
 s.HypothesisAssessments,err=r.hypothesisAssessments(ctx,0);if err!=nil{return s,err}
 s.AlignedReferences,err=r.alignedSeries(ctx,"");if err!=nil{return s,err}
 s.DiagnosticReferences,err=r.diagnosticReferences(ctx,"");if err!=nil{return s,err}
 s.EvidenceLibrary,err=r.evidenceLibrary(ctx);if err!=nil{return s,err}
 s.Experiments,err=r.experiments(ctx);if err!=nil{return s,err}
 s.Objectives,err=r.objectives(ctx);if err!=nil{return s,err}
 if err=r.db.QueryRowContext(ctx,"SELECT objective_id FROM research_selection WHERE id=1").Scan(&s.SelectedObjective);err!=nil{return s,err}
 if err=r.scheduleObjectives(ctx,s.Objectives,s.SelectedObjective);err!=nil{return s,err}
 s.History,err=r.recentObjectiveHistory(ctx);if err!=nil{return s,err}
 s.Observations,err=r.pendingObservations(ctx);if err!=nil{return s,err}
 s.ScriptReviews,err=r.scriptReviews(ctx);if err!=nil{return s,err}
 s.ValidationCandidates,err=r.validationCandidates(ctx);if err!=nil{return s,err}
 s.RegisteredDecoders,err=r.registeredDecoders(ctx);if err!=nil{return s,err}
 s.ActiveRun,err=r.activeRun(ctx);if err!=nil{return s,err}
 s.ProviderSettings=researchProviderPublicSettings();s.ProviderCards,err=r.providerCards(ctx);if err!=nil{return s,err};s.LLMConfigured=len(s.ProviderCards)>0
 s.LLMActive=r.activityKind=="llm"
 s.LocalLLMActive=r.activityKind=="local_llm"
 s.ScriptActive=r.activityKind=="script"
 s.ActivityHistory,err=r.activityHistory(ctx,time.Now().UnixMilli());if err!=nil{return s,err}
 s.ProviderHealth,err=r.providerHealth(ctx);if err!=nil{return s,err}
 s.Usage,err=r.usageStatus(ctx);if err!=nil{return s,err}
 if err=r.db.QueryRowContext(ctx,"SELECT COALESCE((SELECT state FROM research_plans ORDER BY created_at DESC,batch_id DESC LIMIT 1),''),(SELECT COUNT(*) FROM research_plans WHERE day=?)+(SELECT COUNT(*) FROM research_feedback WHERE day=?)+(SELECT COUNT(*) FROM research_run_evidence WHERE day=?)+(SELECT COUNT(*) FROM research_objective_steps WHERE day=?)",time.Now().UTC().Format("2006-01-02"),time.Now().UTC().Format("2006-01-02"),time.Now().UTC().Format("2006-01-02"),time.Now().UTC().Format("2006-01-02")).Scan(&s.LastPlanState,&s.RequestsToday);err!=nil{return s,err}
 switch {
 case !r.enabled:s.LLMActivity="Automatic research is disabled."
 case s.ActiveRun!=nil:s.LLMActive=false;s.LLMActivity="Waiting for the controlled experiment to finish."
 case s.ProtectionReason!="":s.LLMActive=false;s.LLMActivity="Research paused to protect normal vehicle operation: "+s.ProtectionReason
 case r.state=="experiment_analysis":s.LLMActivity="Comparing baseline, action and settling data from your experiment."
 case r.state=="experiment_review"&&s.LLMActive:s.LLMActivity="Reviewing the evidence from your controlled experiment."
 case r.state=="reviewing"&&s.LLMActive:s.LLMActivity="Evaluating analysis results and deciding whether further investigation is needed."
 case r.state=="objective_planning":s.LLMActivity="Selecting the next evidence-led investigation step."
 case r.state=="objective_testing":s.LLMActivity="Executing a bounded technical research operation."
 case s.LLMActive:s.LLMActivity="Reviewing investigation evidence."
 case r.state=="analysing":s.LLMActivity="Running a generated analysis script locally on the Pi."
 case !s.LLMConfigured:s.LLMActivity="An AI provider needs configuring."
 case r.state=="awaiting_objective_planner":s.LLMActivity="Waiting for the objective-driven investigation planner. Sequential historical scanning is disabled."
 case r.state=="worker_error":s.LLMActivity="Local research encountered an error. Waiting to retry."
 case s.SchedulerReason!="":s.LLMActivity=s.SchedulerReason

 case s.LastPlanState=="failed":s.LLMActivity="The last AI request was unsuccessful. Waiting for the next eligible investigation."
 case s.LastPlanState=="interrupted"||s.LastPlanState=="requested":s.LLMActivity="The last AI investigation was interrupted."
 default:s.LLMActivity="Waiting for the next eligible investigation step."
 }
 return s,nil
}

type researchProfile struct {
 Interface string `json:"interface"`
 CANID int64 `json:"can_id"`
 Extended bool `json:"extended"`
 DLC int `json:"dlc"`
 Frames int `json:"frames"`
 ChangedMask []int `json:"changed_mask"`
 first []byte
}

func (r *researchService) analyseBatch(parent context.Context) error {
 r.mu.Lock()
 if !r.enabled {r.mu.Unlock();return nil}
 if active,err:=r.activeRun(parent);err!=nil||active!=nil{r.mu.Unlock();return err}
 ctx,cancel:=context.WithTimeout(parent,3*time.Second)
 r.cancel=cancel
 r.mu.Unlock()
 defer func(){cancel();r.mu.Lock();r.cancel=nil;r.mu.Unlock()}()
 var watermark int64
 if err:=r.db.QueryRowContext(ctx,"SELECT watermark FROM research_settings WHERE id=1").Scan(&watermark);err!=nil{return err}
 rows,err:=r.source.QueryContext(ctx,`SELECT id,interface,can_id,is_extended,dlc,data,is_remote,is_error FROM can_frames WHERE id>? ORDER BY id LIMIT 2048`,watermark)
 if err!=nil{return err}
 defer rows.Close()
 profiles:=map[struct{bus string;id int64;ext bool;dlc int}]*researchProfile{}
 var first,last int64
 count:=0
 for rows.Next(){
 var id,cid int64
 var bus string
 var ext,remote,bad bool
 var dlc int
 var data []byte
 if err:=rows.Scan(&id,&bus,&cid,&ext,&dlc,&data,&remote,&bad);err!=nil{return err}
 if first==0{first=id};last=id
 if (bus!="can0"&&bus!="can1")||remote||bad||dlc<0||dlc>8||len(data)<dlc{continue}
 key:=struct{bus string;id int64;ext bool;dlc int}{bus,cid,ext,dlc}
 p:=profiles[key]
 if p==nil{p=&researchProfile{Interface:bus,CANID:cid,Extended:ext,DLC:dlc,ChangedMask:make([]int,dlc),first:append([]byte(nil),data[:dlc]...)};profiles[key]=p}
 p.Frames++;count++
 for i:=0;i<dlc;i++{p.ChangedMask[i]|=int(p.first[i]^data[i])}
 }
 if err:=rows.Err();err!=nil{return err}
 rows.Close()
 r.mu.Lock();defer r.mu.Unlock()
 if !r.enabled||ctx.Err()!=nil{return ctx.Err()}
 if last==0{r.state="gathering";return nil}
 summary:=make([]*researchProfile,0,len(profiles))
 for _,p:=range profiles{summary=append(summary,p)}
 data,err:=json.Marshal(summary);if err!=nil{return err}
 tx,err:=r.db.BeginTx(ctx,nil);if err!=nil{return err};defer tx.Rollback()
 if count>0{if _,err=tx.ExecContext(ctx,"INSERT INTO research_batches(first_frame,last_frame,physical_frames,summary,created_at) VALUES(?,?,?,?,?)",first,last,count,string(data),time.Now().UTC().Format(time.RFC3339));err!=nil{return err}}
 for _,p:=range summary{if err=persistResearchProfile(ctx,tx,p,first,last);err!=nil{return err}}
 if _,err=tx.ExecContext(ctx,"UPDATE research_settings SET watermark=? WHERE id=1",last);err!=nil{return err}
 if err=tx.Commit();err!=nil{return err}
 r.state="gathering"
 return nil
}

func (r *researchService) run(ctx context.Context){
 for {
 if ctx.Err()!=nil{return}
 delay:=30*time.Second
 r.guardedCycle(ctx,func(cycle context.Context){
 r.mu.Lock();enabled:=r.enabled;active,activeErr:=r.activeRun(cycle);r.mu.Unlock()
 if !enabled||activeErr!=nil||active!=nil{return}
 // Preserve existing controlled experiments, but never start a blind historical scan.
 if handled,err:=r.processExperiment(cycle);handled||err!=nil{if err!=nil&&!errors.Is(err,context.Canceled){log.Printf("Experiment evidence: %v",err)};return}
 // Execute a queued hypothesis-specific script before another planning request.
 if image:=os.Getenv("CAN_RESEARCH_IMAGE");image!=""{if handled,err:=r.runObjectiveScript(cycle,researchSandbox{image:image});handled||err!=nil{if err!=nil&&!errors.Is(err,context.Canceled){log.Printf("Objective script: %v",err)};return}}
 // Index one small local evidence chunk; keep planner and telemetry responsive.
 finishIndex:=r.showOperation("Checking historical evidence index",0)
 if err:=r.evidenceIndexStep(cycle);err!=nil&&!errors.Is(err,context.Canceled){log.Printf("Evidence index: %v",err)}
 finishIndex()
 finishComparison:=r.showOperation("Checking historical experiment comparisons",0)
 if err:=r.historicalComparisonStep(cycle);err!=nil&&!errors.Is(err,context.Canceled){log.Printf("Historical comparison: %v",err)}
 finishComparison()
 if handled,err:=r.localHypothesisStep(cycle);handled||err!=nil{if err!=nil&&!errors.Is(err,context.Canceled){log.Printf("Local hypothesis test: %v",err)};if handled{return}}
 // Catalogue suggestions do not authorise detailed investigations.
 if handled,err:=r.opportunityStep(cycle);handled||err!=nil{if err!=nil&&!errors.Is(err,context.Canceled){log.Printf("Opportunity catalogue: %v",err)};return}
 // Only objective-led steps run automatically. Legacy scanning stays disconnected.
 if err:=r.objectiveStep(cycle);err!=nil&&!errors.Is(err,context.Canceled){log.Printf("Objective research: %v",err);r.mu.Lock();if r.enabled{r.state="worker_error"};r.mu.Unlock()}

 })
 timer:=time.NewTimer(delay)
 select{case <-ctx.Done():timer.Stop();return;case <-timer.C:}
 }
}

func (r *researchService) handle(w http.ResponseWriter,req *http.Request){
 w.Header().Set("Cache-Control","no-store")
 ctx,cancel:=context.WithTimeout(req.Context(),4*time.Second);defer cancel()
 switch req.Method{
 case http.MethodGet:
 case http.MethodPost:
 // JSON plus a custom header blocks ordinary cross-origin forms. The app
 // still relies on its existing trusted-LAN access boundary.
 if !strings.HasPrefix(req.Header.Get("Content-Type"),"application/json")||req.Header.Get("X-Research-Control")!="1"{writeJSON(w,403,map[string]string{"error":"Invalid control request"});return}
 var input struct{SelectedObjective *int64 `json:"selected_objective"`; Enabled *bool `json:"enabled"`; MaxExecutions *int64 `json:"max_executions"`; RunAction string `json:"run_action"`; RunID int64 `json:"run_id"`; RunStage string `json:"run_stage"`; ObservationID int64 `json:"observation_id"`; ObservationAnswer string `json:"observation_answer"`; ObservationShare bool `json:"observation_share"`; ScriptID int64 `json:"script_id"`; ScriptReview string `json:"script_review"`; ValidationHypothesisID int64 `json:"validation_hypothesis_id"`; ValidationVoltage *float64 `json:"validation_voltage"`; RegisterHypothesisID int64 `json:"register_hypothesis_id"`}
 dec:=json.NewDecoder(http.MaxBytesReader(w,req.Body,1024));dec.DisallowUnknownFields()
 if dec.Decode(&input)!=nil||dec.Decode(new(any))!=io.EOF{writeJSON(w,400,map[string]string{"error":"Expected enabled boolean or max_executions integer (0 means unlimited)"});return}
 if input.SelectedObjective!=nil{if input.Enabled!=nil||input.MaxExecutions!=nil||input.RunAction!=""||input.RunID!=0||input.RunStage!=""||input.ObservationID!=0||input.ObservationAnswer!=""||input.ObservationShare||input.ScriptID!=0||input.ScriptReview!=""||input.ValidationHypothesisID!=0||input.ValidationVoltage!=nil||input.RegisterHypothesisID!=0{writeJSON(w,400,map[string]string{"error":"Provide only the selected objective"});return};if err:=r.selectObjective(ctx,*input.SelectedObjective);err!=nil{writeJSON(w,409,map[string]string{"error":err.Error()});return}}else if input.RegisterHypothesisID!=0{if input.RegisterHypothesisID<0||input.ValidationHypothesisID!=0||input.ValidationVoltage!=nil||input.Enabled!=nil||input.MaxExecutions!=nil||input.RunAction!=""||input.RunID!=0||input.RunStage!=""||input.ObservationID!=0||input.ObservationAnswer!=""||input.ObservationShare||input.ScriptID!=0||input.ScriptReview!=""{writeJSON(w,400,map[string]string{"error":"Invalid registration request"});return};if err:=r.registerValidatedDecoder(ctx,input.RegisterHypothesisID);err!=nil{writeJSON(w,409,map[string]string{"error":err.Error()});return}}else if input.ValidationHypothesisID!=0||input.ValidationVoltage!=nil{if input.ValidationHypothesisID<=0||input.ValidationVoltage==nil||input.Enabled!=nil||input.MaxExecutions!=nil||input.RunAction!=""||input.RunID!=0||input.RunStage!=""||input.ObservationID!=0||input.ObservationAnswer!=""||input.ObservationShare||input.ScriptID!=0||input.ScriptReview!=""{writeJSON(w,400,map[string]string{"error":"Invalid validation request"});return};v,err:=r.recordVoltageReference(ctx,input.ValidationHypothesisID,*input.ValidationVoltage);if err!=nil{writeJSON(w,409,map[string]string{"error":err.Error()});return};writeJSON(w,200,v);return}else if input.ScriptID!=0{if input.ScriptID<0||input.Enabled!=nil||input.MaxExecutions!=nil||input.RunAction!=""||input.RunID!=0||input.RunStage!=""||input.ObservationID!=0||input.ObservationAnswer!=""||input.ObservationShare{writeJSON(w,400,map[string]string{"error":"Invalid script review request"});return};if err:=r.reviewScript(ctx,input.ScriptID,input.ScriptReview);err!=nil{writeJSON(w,409,map[string]string{"error":"Invalid or unavailable script result"});return}}else if input.ScriptReview!=""{writeJSON(w,400,map[string]string{"error":"Script ID required"});return}else if input.ObservationID!=0{if input.ObservationID<0||input.Enabled!=nil||input.MaxExecutions!=nil||input.RunAction!=""||input.RunID!=0||input.RunStage!=""{writeJSON(w,400,map[string]string{"error":"Invalid observation request"});return};if err:=r.answerObservation(ctx,input.ObservationID,input.ObservationAnswer,input.ObservationShare);err!=nil{writeJSON(w,409,map[string]string{"error":"Observation unavailable or invalid answer"});return}}else if input.ObservationAnswer!=""||input.ObservationShare{writeJSON(w,400,map[string]string{"error":"Observation ID required"});return}else if input.RunAction!=""{if input.Enabled!=nil||input.MaxExecutions!=nil||input.RunID<=0{writeJSON(w,400,map[string]string{"error":"Invalid experiment request"});return};if err:=r.changeRun(ctx,input.RunID,input.RunAction,input.RunStage);err!=nil{writeJSON(w,409,map[string]string{"error":err.Error()});return}}else if (input.Enabled==nil)==(input.MaxExecutions==nil){writeJSON(w,400,map[string]string{"error":"Provide exactly one setting"});return}else if input.Enabled!=nil{if err:=r.setEnabled(ctx,*input.Enabled);err!=nil{writeJSON(w,503,map[string]string{"error":"Could not save setting"});return}}else{
 if *input.MaxExecutions<0||*input.MaxExecutions>9007199254740991{writeJSON(w,400,map[string]string{"error":"Invalid execution limit"});return}
 r.mu.Lock();_,err:=r.db.ExecContext(ctx,"UPDATE research_execution_policy SET max_executions=? WHERE id=1",*input.MaxExecutions);r.mu.Unlock()
 if err!=nil{writeJSON(w,503,map[string]string{"error":"Could not save execution limit"});return}
 }
 default:w.Header().Set("Allow","GET, POST");writeJSON(w,405,map[string]string{"error":"Method not allowed"});return
 }
 status,err:=r.status(ctx);if err!=nil{writeJSON(w,503,map[string]string{"error":"Research status unavailable"});return}
 writeJSON(w,200,status)
}

func(r *researchService) showOperation(label string,objective int64)func(){
 r.mu.Lock();r.currentOperation=label;r.currentObjective=objective;r.mu.Unlock()
 return func(){r.mu.Lock();r.currentOperation="";r.currentObjective=0;r.mu.Unlock()}
}

func(r *researchService) setSchedulerReason(reason string){r.mu.Lock();r.schedulerReason=reason;r.mu.Unlock()}
