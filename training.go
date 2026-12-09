package main

import (
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"
)

type trainingPhaseDefinition struct {
	Key string
	Label string
	Instruction string
	Kind string
	DurationSeconds int
}
type trainingProtocolDefinition struct {
	Key string
	Title string
	Description string
	Phases []trainingPhaseDefinition
}
const trainingObservationDurationSeconds = 8
const trainingActionDurationSeconds = 5
const vehicleBaselineProtocolKey = "vehicle_baseline"

func observationPhase(key,label,instruction string) trainingPhaseDefinition {
	return trainingPhaseDefinition{Key:key,Label:label,Instruction:instruction,Kind:"observe",DurationSeconds:trainingObservationDurationSeconds}
}
func actionPhase(key,label,instruction string) trainingPhaseDefinition {
	instruction = prepareTrainingAction(instruction)
	return trainingPhaseDefinition{Key:key,Label:label,Instruction:instruction,Kind:"prepare",DurationSeconds:trainingActionDurationSeconds}
}

func prepareTrainingAction(instruction string) string {
	return "Do this now: " + instruction + " The next recording starts automatically."
}

func trainingObservationInstruction(key string, returning bool) string {
	switch {
	case strings.Contains(key, "clutch"):
		if returning { return "Keep the clutch pedal fully released." }
		return "Keep the clutch pedal fully depressed."
	case strings.Contains(key, "brake"):
		if returning { return "Keep the brake pedal fully released and untouched for the full eight-second recording." }
		return "Keep pressing and holding the brake pedal steadily for the full eight-second recording. Do not release it until the countdown ends."
	case strings.Contains(key, "accelerator"):
		if returning { return "Keep the accelerator fully released and untouched for the full eight-second recording." }
		return "Keep the accelerator at the same moderate position for the full eight-second recording. Do not release it until the countdown ends."
	case strings.HasPrefix(key, "gear_"):
		if returning { return "Keep the lever in neutral and the clutch fully depressed for the full eight-second recording." }
		return "Keep the selected gear engaged and the clutch fully depressed for the full eight-second recording. Do not move the lever or release the clutch."
	case strings.Contains(key, "window"):
		if strings.Contains(key, "_short") || strings.Contains(key, "_long") {
			return "Keep the switch released for the full eight-second recording. Allow the window to continue moving or stop naturally, and do not touch the switch again."
		}
		return "Leave the window in its current position and keep the switch released for the full eight-second recording. Do not touch the switch."
	case strings.Contains(key, "lock"):
		return "Leave the doors in their current locked or unlocked state for the full eight-second recording. Do not operate the locking controls."
	case strings.Contains(key, "door"):
		return "Leave the door in its current open or closed position for the full eight-second recording. Do not touch it."
	case strings.Contains(key, "hazards"):
		return "Leave the hazard switch untouched while the lights are observed for the full eight seconds."
	case strings.Contains(key, "ignition"):
		return "Leave the key in its current ignition position and do not touch it for the full eight-second recording."
	default:
		return "The eight-second recording starts now. Leave the control untouched and keep the resulting vehicle state unchanged until the countdown ends."
	}
}
func trainingProtocol(key,title,description string,phases ...trainingPhaseDefinition) trainingProtocolDefinition {
	return trainingProtocolDefinition{Key:key,Title:title,Description:description,Phases:phases}
}

func vehicleBaselineTrainingProtocol() trainingProtocolDefinition {
	observe := func(key, label, instruction string, seconds int) trainingPhaseDefinition {
		return trainingPhaseDefinition{Key: key, Label: label, Instruction: instruction, Kind: "observe", DurationSeconds: seconds}
	}
	action := func(key, label, instruction string) trainingPhaseDefinition {
		return trainingPhaseDefinition{Key: key, Label: label, Instruction: prepareTrainingAction(instruction), Kind: "prepare", DurationSeconds: trainingActionDurationSeconds}
	}
	return trainingProtocol(vehicleBaselineProtocolKey, "Vehicle background baseline",
		"Required first recording. It captures ignition positions 0, I and II, the return transition and the settled states. Keep the vehicle stationary, handbrake firmly applied and engine OFF throughout. Do not operate any other controls.",
		observe("baseline_position_0_initial", "Ignition position 0 · initial", "Keep the key at position 0. Leave all other controls untouched.", 60),
		action("baseline_to_position_1", "Turn key to position I", "Turn the key to position I. Do not turn it further."),
		observe("baseline_position_1_settled", "Ignition position I · settled", "Leave the key in position I. Do not touch any other control.", 60),
		action("baseline_to_position_2", "Turn key to position II", "Turn the key to position II. Do not turn to the start position or start the engine."),
		observe("baseline_position_2_settled", "Ignition position II · settled", "Leave the key in position II. The engine must remain OFF.", 90),
		action("baseline_return_to_position_1", "Return key to position I", "Turn the key back to position I. Do not turn it to position 0."),
		observe("baseline_position_1_transition", "Position II → I · transition and residual", "Keep the key in position I. Leave all other controls untouched while transition and residual activity are recorded.", 30),
		observe("baseline_position_1_settled_return", "Ignition position I · settled return", "Keep the key in position I. Do not touch any other control.", 60),
		action("baseline_return_to_position_0", "Return key to position 0", "Turn the key back to position 0."),
		observe("baseline_position_0_returned", "Ignition position 0 · returned", "Leave the key at position 0. Do not touch any other control.", 60),
	)
}

func ignitionTrainingProtocol() trainingProtocolDefinition {
	return trainingProtocol("ignition", "Ignition positions 0, I and II",
		"Record the settled states at positions 0, I and II, plus the transition and residual activity when returning from II to I.",
		observationPhase("ignition_position_0_baseline", "Position 0 · baseline", "Keep the key at position 0. Do not touch it."),
		actionPhase("ignition_to_position_1", "Turn key to position I", "Turn the key to position I."),
		observationPhase("ignition_position_1", "Position I · settled", "Leave the key in position I."),
		actionPhase("ignition_to_position_2", "Turn key to position II", "Turn the key to position II. Do not start the engine."),
		observationPhase("ignition_position_2", "Position II · settled", "Leave the key in position II."),
		actionPhase("ignition_return_to_position_1", "Return key to position I", "Turn the key back to position I."),
		observationPhase("ignition_position_1_transition", "Position II → I · transition", "Keep the key in position I. This records transition and residual activity."),
		observationPhase("ignition_position_1_settled", "Position I · settled", "Keep the key in position I."),
		actionPhase("ignition_return_to_position_0", "Return key to position 0", "Turn the key to position 0."),
		observationPhase("ignition_position_0_returned", "Position 0 · returned", "Leave the key at position 0."),
	)
}

func trainingPrerequisiteError(protocol string) error {
	if strings.HasPrefix(protocol, "gear_") {
		return fmt.Errorf("gear-selection training is locked until the clutch pedal's CAN state has been independently identified and verified")
	}
	return nil
}
func repeatedTrainingProtocol(key,title,description,baselineLabel,baselineInstruction,actionLabel,actionInstruction,returnLabel,returnInstruction string) trainingProtocolDefinition {
	phases:=[]trainingPhaseDefinition{observationPhase(key+"_baseline",baselineLabel,baselineInstruction)}
	for repetition:=1; repetition<=2; repetition++ {
		suffix:=fmt.Sprintf("_repeat_%d",repetition)
		phases=append(phases,
			actionPhase(key+"_action"+suffix,fmt.Sprintf("%s · repetition %d",actionLabel,repetition),actionInstruction),
			observationPhase(key+"_observed"+suffix,actionLabel+" · recording",trainingObservationInstruction(key,false)),
			actionPhase(key+"_return"+suffix,fmt.Sprintf("%s · repetition %d",returnLabel,repetition),returnInstruction),
			observationPhase(key+"_returned"+suffix,returnLabel+" · recording",trainingObservationInstruction(key,true)),
		)
	}
	return trainingProtocol(key,title,description,phases...)
}
func windowTrainingProtocol(key,title,window,direction,press,starting string) trainingProtocolDefinition {
	baseline:="Before starting, position the "+window+" window as follows: "+starting+". With ignition at position II and the engine OFF, confirm it is already in that position. Keep the window path clear."
	action:="Use the "+window+" window switch. "+press+" Keep hands, fingers and objects clear of the window opening."
	returning:="Use the opposite direction to return the "+window+" window to its original starting position ("+starting+"). Release the switch once it reaches that position. Keep the window path clear."
	return repeatedTrainingProtocol(key,"Observe "+title,"The same window movement is performed twice, returning to the starting position between repetitions.","Starting window position",baseline,"Move window "+direction,action,"Return window to starting position",returning)
}
func gearTrainingProtocol(key,gear string) trainingProtocolDefinition {
	baseline:="With the vehicle stationary on level ground, handbrake firmly applied and engine OFF, confirm the lever is in neutral. Do not touch the pedals or lever during the observation."
	selectGear:="Turn ignition to position II without starting the engine. Keep the handbrake firmly applied. Fully depress the clutch, select "+gear+" without forcing the lever, then keep the clutch depressed and lever steady."
	returnNeutral:="With the clutch still fully depressed, return the lever to neutral. Never force the lever. Keep the engine OFF and handbrake applied."
	return repeatedTrainingProtocol(key,"Select "+gear+" gear","Select "+gear+" twice, returning to neutral between repetitions.","Gearbox in neutral",baseline,"Select "+gear,selectGear,"Return to neutral",returnNeutral)
}
func doorTrainingProtocol(key, title, door string) trainingProtocolDefinition {
  baseline := "With the vehicle stationary, handbrake firmly applied and engine OFF, make sure the " + door + " is fully closed. Keep the ignition OFF."
  open := "Open the " + door + " fully and leave it open. Keep clear of the door's movement and do not touch other controls."
  close := "Close the " + door + " fully and make sure it latches. Keep clear of the door's movement."
  return repeatedTrainingProtocol(key, title, "Open and close the same door twice, recording each state separately.", "Door closed baseline", baseline, "Open " + door, open, "Close " + door, close)
}

func lockStateTrainingProtocol(key, title, scope string) trainingProtocolDefinition {
  baseline := "Keep the vehicle stationary with the engine OFF. Keep the key/fob with you at all times and leave the driver's window open so you cannot lock yourself out. Confirm the " + scope + " are unlocked. Do not operate any other control."
  lock := "Use the vehicle's normal central-locking control to lock the " + scope + ". Keep the key/fob with you and do not shut the driver's window."
  unlock := "Use the normal unlock control to unlock the " + scope + ". Confirm the doors are unlocked before continuing."
  return repeatedTrainingProtocol(key, title, "Record the locked and unlocked states twice. Keep the key/fob with you throughout.", "Unlocked baseline", baseline, "Lock " + scope, lock, "Unlock " + scope, unlock)
}

func momentaryButtonTrainingProtocol(key, title, control, instruction string) trainingProtocolDefinition {
  baseline := "With the vehicle stationary, handbrake firmly applied, ignition at position II and engine OFF, leave the " + control + " released. Do not touch any other control during the observation."
  press := instruction + " Press once, then release immediately. Do not hold the button."
  observed := "Leave the " + control + " fully released and do not touch any other controls. Recording will continue for eight seconds."
  phases := []trainingPhaseDefinition{
    observationPhase(key+"_baseline", control+" released baseline", baseline),
    actionPhase(key+"_press_1", "Press "+control+" · repetition 1", press),
    observationPhase(key+"_observed_1", "After press · recording", observed),
    actionPhase(key+"_press_2", "Press "+control+" · repetition 2", press),
    observationPhase(key+"_observed_2", "After press · recording", observed),
  }
  return trainingProtocol(key, title, "Briefly press and release the control twice, with a separate eight-second recording after each press.", phases...)
}

var trainingProtocols=map[string]trainingProtocolDefinition{
	vehicleBaselineProtocolKey:vehicleBaselineTrainingProtocol(),
	"ignition":ignitionTrainingProtocol(),
	"clutch":repeatedTrainingProtocol("clutch","Clutch pedal","Press and release the clutch pedal twice.","Clutch released baseline","Vehicle stationary on level ground, handbrake firmly applied, engine OFF and gearbox in neutral. Keep the clutch fully released.","Press clutch pedal","Fully depress the clutch pedal and hold it steadily.","Release clutch pedal","Release the clutch pedal fully."),
	"brake":repeatedTrainingProtocol("brake","Brake pedal","Press and release the brake pedal twice.","Brake released baseline","With ignition at position II and engine OFF, keep the brake pedal completely released.","Press brake pedal","Press and hold the brake pedal steadily.","Release brake pedal","Release the brake pedal fully."),
	"accelerator":repeatedTrainingProtocol("accelerator","Accelerator pedal","Press and release the accelerator twice with the engine OFF.","Accelerator released baseline","With ignition at position II and engine OFF, keep the accelerator completely released.","Press accelerator","Press the accelerator smoothly to a moderate position and hold it steady. Do not start the engine.","Release accelerator","Release the accelerator fully and leave it untouched."),
	"hazards":repeatedTrainingProtocol("hazards","Hazard warning switch","Switch the hazards on and off twice, recording the automatic flashing separately.","Hazards OFF baseline","With ignition OFF, confirm the hazard warning lights are not flashing.","Switch hazards ON","Press the hazard warning switch once to activate the hazards, then release it. Do not operate any other control.","Switch hazards OFF","Press the hazard warning switch once to deactivate the hazards, then release it."),
	"passenger_window_up":windowTrainingProtocol("passenger_window_up","Passenger window up","passenger","up","Press and hold the UP switch until the window reaches its upper position, then release.","partly open"),
	"passenger_window_down":windowTrainingProtocol("passenger_window_down","Passenger window down","passenger","down","Press and hold the DOWN switch until the window reaches its lower position, then release.","partly open"),
	"driver_window_up_short":windowTrainingProtocol("driver_window_up_short","Driver window up · short press","driver","up","Give the UP switch a brief tap (less than half a second), then release it. Observe whether the window continues after release.","partly open"),
	"driver_window_down_short":windowTrainingProtocol("driver_window_down_short","Driver window down · short press","driver","down","Give the DOWN switch a brief tap (less than half a second), then release it. Observe whether the window continues after release.","partly open"),
	"driver_window_up_long":windowTrainingProtocol("driver_window_up_long","Driver window up · long press","driver","up","Hold the UP switch continuously for about two seconds, then release it. Observe whether the window continues after release.","partly open"),
	"driver_window_down_long":windowTrainingProtocol("driver_window_down_long","Driver window down · long press","driver","down","Hold the DOWN switch continuously for about two seconds, then release it. Observe whether the window continues after release.","partly open"),
	"gear_1":gearTrainingProtocol("gear_1","1st gear"),"gear_2":gearTrainingProtocol("gear_2","2nd gear"),"gear_3":gearTrainingProtocol("gear_3","3rd gear"),
	"gear_4":gearTrainingProtocol("gear_4","4th gear"),"gear_5":gearTrainingProtocol("gear_5","5th gear"),"gear_6":gearTrainingProtocol("gear_6","6th gear"),"gear_reverse":gearTrainingProtocol("gear_reverse","reverse gear"),

  "driver_door": doorTrainingProtocol("driver_door", "Driver door open / closed", "driver door"),
  "passenger_door": doorTrainingProtocol("passenger_door", "Passenger door open / closed", "passenger door"),
  "sliding_door": doorTrainingProtocol("sliding_door", "Sliding door open / closed", "sliding door"),
  "front_doors_lock": lockStateTrainingProtocol("front_doors_lock", "Front doors locked / unlocked", "front doors"),
  "all_doors_lock": lockStateTrainingProtocol("all_doors_lock", "All doors locked / unlocked", "all doors"),
  "lock_button": momentaryButtonTrainingProtocol("lock_button", "Door lock button", "dashboard LOCK button", "Press the dashboard LOCK button once."),
  "unlock_button": momentaryButtonTrainingProtocol("unlock_button", "Door unlock button", "dashboard UNLOCK button", "Press the dashboard UNLOCK button once."),
  "infotainment_left": momentaryButtonTrainingProtocol("infotainment_left", "Infotainment menu · left", "infotainment LEFT button", "Press the LEFT navigation button once."),
  "infotainment_right": momentaryButtonTrainingProtocol("infotainment_right", "Infotainment menu · right", "infotainment RIGHT button", "Press the RIGHT navigation button once."),
  "infotainment_up": momentaryButtonTrainingProtocol("infotainment_up", "Infotainment menu · up", "infotainment UP button", "Press the UP navigation button once."),
  "infotainment_down": momentaryButtonTrainingProtocol("infotainment_down", "Infotainment menu · down", "infotainment DOWN button", "Press the DOWN navigation button once."),
  "infotainment_ok": momentaryButtonTrainingProtocol("infotainment_ok", "Infotainment menu · OK", "infotainment OK button", "Press the OK navigation button once."),
  "speed_limiter": momentaryButtonTrainingProtocol("speed_limiter", "Speed limiter button", "speed limiter / LIM button", "Press the LIM button once."),
  "speed_limiter_plus": momentaryButtonTrainingProtocol("speed_limiter_plus", "Speed limiter · SET / +", "speed limiter SET / + button", "Press the SET / + button once."),
  "speed_limiter_minus": momentaryButtonTrainingProtocol("speed_limiter_minus", "Speed limiter · SET / −", "speed limiter SET / − button", "Press the SET / − button once."),
  "cruise_control": momentaryButtonTrainingProtocol("cruise_control", "Cruise control button", "cruise control ON / OFF button", "Press the cruise control ON / OFF button once."),
  "cruise_set_plus": momentaryButtonTrainingProtocol("cruise_set_plus", "Cruise control · SET / +", "cruise SET / + button", "Press the cruise SET / + button once."),
  "cruise_set_minus": momentaryButtonTrainingProtocol("cruise_set_minus", "Cruise control · SET / −", "cruise SET / − button", "Press the cruise SET / − button once."),
  "cruise_resume": momentaryButtonTrainingProtocol("cruise_resume", "Cruise control · RES", "cruise RES button", "Press the RES button once."),
  "cruise_cancel": momentaryButtonTrainingProtocol("cruise_cancel", "Cruise control · CANCEL", "cruise CANCEL button", "Press the CANCEL button once."),
}

type TrainingManager struct {
	db          *sql.DB
	capture     *CaptureManager
	mu          sync.Mutex
	clockMu     sync.Mutex
	phaseClocks map[int64]trainingPhaseClock
}
type trainingStartRequest struct {
	Protocol string `json:"protocol"`
	Bitrate  int    `json:"bitrate"`
}
type trainingActionRequest struct {
	SessionID int64 `json:"session_id"`
	Aborted   bool  `json:"aborted,omitempty"`
}
type trainingPhaseStatus struct {
	Sequence     int    `json:"sequence"`
	Key          string `json:"key"`
	Label        string `json:"label"`
	Instruction string `json:"instruction"`
	Kind string `json:"kind"`
	DurationSeconds int `json:"duration_seconds"`
	RemainingMilliseconds int64 `json:"remaining_milliseconds"`
	StartedAt    string `json:"started_at"`
	StartFrameID int64  `json:"start_frame_id"`
}

type trainingMessageResult struct {
	CANID            string `json:"can_id"`
	FramesSaved      int64  `json:"frames_saved"`
	DistinctPayloads int64  `json:"distinct_payloads"`
}

type trainingPhaseResult struct {
	Sequence       int                     `json:"sequence"`
	Key            string                  `json:"key"`
	Label          string                  `json:"label"`
	StartedAt      string                  `json:"started_at"`
	EndedAt        string                  `json:"ended_at"`
	FramesSaved    int64                   `json:"frames_saved"`
	DistinctCANIDs int                     `json:"distinct_can_ids"`
	CANIDs         []string                `json:"can_ids"`
	Messages       []trainingMessageResult `json:"messages"`
}

type trainingSessionStatus struct {
	ID             int64                 `json:"id"`
	Protocol       string                `json:"protocol"`
	Title          string                `json:"title"`
	Status         string                `json:"status"`
	StartedAt      string                `json:"started_at"`
	EndedAt        string                `json:"ended_at"`
	CaptureID      int64                 `json:"capture_id"`
	Interface      string                `json:"interface"`
	Bitrate        int                   `json:"bitrate"`
	PhaseIndex     int                   `json:"phase_index"`
	PhaseCount     int                   `json:"phase_count"`
	Phase          *trainingPhaseStatus  `json:"phase"`
	FramesSaved    int64                 `json:"frames_saved"`
	DistinctCANIDs int                   `json:"distinct_can_ids"`
	Phases         []trainingPhaseResult `json:"phases"`
	Error          string                `json:"error,omitempty"`
}

func NewTrainingManager(db *sql.DB, capture *CaptureManager) *TrainingManager {
	return &TrainingManager{db: db, capture: capture, phaseClocks: make(map[int64]trainingPhaseClock)}
}

func createTrainingSession(db *sql.DB, protocol string, captureID int64) (int64, error) {
	definition, ok := trainingProtocols[protocol]
	if !ok {
		return 0, fmt.Errorf("unknown training protocol %q", protocol)
	}
	if err := trainingPrerequisiteError(protocol); err != nil {
		return 0, err
	}
	tx, err := db.Begin()
	if err != nil {
		return 0, err
	}
	rollback := func(cause error) (int64, error) { _ = tx.Rollback(); return 0, cause }
	var active int
	if err := tx.QueryRow("SELECT COUNT(*) FROM training_sessions WHERE status = 'running'").Scan(&active); err != nil {
		return rollback(err)
	}
	if active != 0 {
		return rollback(fmt.Errorf("a guided training session is already running"))
	}
	if protocol != vehicleBaselineProtocolKey {
		var baselineExists int
		if err := tx.QueryRow("SELECT EXISTS(SELECT 1 FROM vehicle_baselines WHERE frame_count > 0 AND distinct_can_ids > 0)").Scan(&baselineExists); err != nil {
			return rollback(fmt.Errorf("cannot verify the required vehicle baseline: %w", err))
		}
		if baselineExists == 0 {
			return rollback(fmt.Errorf("complete and save the vehicle background baseline before starting any other test"))
		}
	}
	var networkID sql.NullInt64
	var iface string
	var bitrate sql.NullInt64
	if err := tx.QueryRow("SELECT network_id, interface, bitrate FROM captures WHERE id = ?", captureID).Scan(&networkID, &iface, &bitrate); err != nil {
		return rollback(fmt.Errorf("cannot find capture session %d: %w", captureID, err))
	}
	if iface != "can0" || !networkID.Valid {
		return rollback(fmt.Errorf("guided training requires a recorded physical HS-CAN capture"))
	}
	var frameID int64
	if err := tx.QueryRow("SELECT COALESCE(MAX(id), 0) FROM can_frames WHERE capture_id = ?", captureID).Scan(&frameID); err != nil {
		return rollback(err)
	}
	now := time.Now().UTC().Format(time.RFC3339Nano)
	var bitrateValue any
	if bitrate.Valid {
		bitrateValue = bitrate.Int64
	}
	result, err := tx.Exec("INSERT INTO training_sessions (protocol,status,started_at,capture_id,network_id,interface,bitrate) VALUES (?,'running',?,?,?,?,?)", protocol, now, captureID, networkID.Int64, iface, bitrateValue)
	if err != nil {
		return rollback(fmt.Errorf("cannot create guided training session: %w", err))
	}
	sessionID, err := result.LastInsertId()
	if err != nil {
		return rollback(err)
	}
	first := definition.Phases[0]
	_, err = tx.Exec("INSERT INTO training_phases (training_session_id,sequence,phase_key,label,instruction,started_at,start_frame_id) VALUES (?,1,?,?,?,?,?)", sessionID, first.Key, first.Label, first.Instruction, now, frameID)
	if err != nil {
		return rollback(fmt.Errorf("cannot create initial training phase: %w", err))
	}
	if err := tx.Commit(); err != nil {
		return 0, fmt.Errorf("cannot commit guided training session: %w", err)
	}
	return sessionID, nil
}

func requireTrainingPhaseElapsed(startedAt string, durationSeconds int, now time.Time) error {
	start, err := time.Parse(time.RFC3339Nano, startedAt)
	if err != nil {
		return fmt.Errorf("cannot validate training phase start time: %w", err)
	}
	remaining := start.Add(time.Duration(durationSeconds) * time.Second).Sub(now)
	if remaining > 0 {
		return fmt.Errorf("this phase is still recording; please wait %d more second(s)", int((remaining+time.Second-1)/time.Second))
	}
	return nil
}

func advanceTrainingPhase(db *sql.DB, sessionID int64) error {
	return advanceTrainingPhaseWithCheck(db, sessionID, func(_ int, startedAt string, durationSeconds int) error {
		return requireTrainingPhaseElapsed(startedAt, durationSeconds, time.Now())
	})
}

func advanceTrainingPhaseWithCheck(db *sql.DB, sessionID int64, elapsedCheck func(int, string, int) error) error {
	tx, err := db.Begin()
	if err != nil {
		return err
	}
	rollback := func(cause error) error { _ = tx.Rollback(); return cause }
	var protocol, status string
	var captureID int64
	if err := tx.QueryRow("SELECT protocol,status,capture_id FROM training_sessions WHERE id = ?", sessionID).Scan(&protocol, &status, &captureID); err != nil {
		return rollback(fmt.Errorf("cannot find training session: %w", err))
	}
	if status != "running" {
		return rollback(fmt.Errorf("training session is not running"))
	}
	definition, ok := trainingProtocols[protocol]
	if !ok {
		return rollback(fmt.Errorf("training protocol %q is unavailable", protocol))
	}
	var phaseID int64
	var sequence int
	var phaseStartedAt string
	err = tx.QueryRow("SELECT id,sequence,started_at FROM training_phases WHERE training_session_id = ? AND ended_at IS NULL ORDER BY sequence DESC LIMIT 1", sessionID).Scan(&phaseID, &sequence, &phaseStartedAt)
	if err == sql.ErrNoRows {
		return rollback(fmt.Errorf("training session has no active phase"))
	}
	if err != nil {
		return rollback(err)
	}
	if sequence >= len(definition.Phases) {
		return rollback(fmt.Errorf("the final training phase is already active; finish the session instead"))
	}
	if err := elapsedCheck(sequence, phaseStartedAt, definition.Phases[sequence-1].DurationSeconds); err != nil {
		return rollback(err)
	}
	var frameID int64
	if err := tx.QueryRow("SELECT COALESCE(MAX(id),0) FROM can_frames WHERE capture_id = ?", captureID).Scan(&frameID); err != nil {
		return rollback(err)
	}
	now := time.Now().UTC().Format(time.RFC3339Nano)
	result, err := tx.Exec("UPDATE training_phases SET ended_at = ?,confirmed_at = ?,end_frame_id = ? WHERE id = ? AND ended_at IS NULL", now, now, frameID, phaseID)
	if err != nil {
		return rollback(err)
	}
	changed, err := result.RowsAffected()
	if err != nil {
		return rollback(err)
	}
	if changed != 1 {
		return rollback(fmt.Errorf("training phase changed before it could be confirmed"))
	}
	next := definition.Phases[sequence]
	_, err = tx.Exec("INSERT INTO training_phases (training_session_id,sequence,phase_key,label,instruction,started_at,start_frame_id) VALUES (?,?,?,?,?,?,?)", sessionID, sequence+1, next.Key, next.Label, next.Instruction, now, frameID)
	if err != nil {
		return rollback(fmt.Errorf("cannot create next training phase: %w", err))
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("cannot commit training phase transition: %w", err)
	}
	return nil
}

func finishTrainingSession(db *sql.DB, sessionID int64, finalStatus, reason string) error {
	return finishTrainingSessionWithCheck(db, sessionID, finalStatus, reason, func(_ int, startedAt string, durationSeconds int) error {
		return requireTrainingPhaseElapsed(startedAt, durationSeconds, time.Now())
	})
}

func finishTrainingSessionWithCheck(db *sql.DB, sessionID int64, finalStatus, reason string, elapsedCheck func(int, string, int) error) error {
	if finalStatus != "completed" && finalStatus != "aborted" && finalStatus != "failed" && finalStatus != "interrupted" {
		return fmt.Errorf("invalid final training status %q", finalStatus)
	}
	tx, err := db.Begin()
	if err != nil {
		return err
	}
	rollback := func(cause error) error { _ = tx.Rollback(); return cause }
	var captureID, networkID, bitrate int64
	var status, protocol, sessionStartedAt, iface string
	if err := tx.QueryRow("SELECT capture_id,network_id,COALESCE(bitrate,0),status,protocol,started_at,interface FROM training_sessions WHERE id = ?", sessionID).Scan(&captureID, &networkID, &bitrate, &status, &protocol, &sessionStartedAt, &iface); err != nil {
		return rollback(fmt.Errorf("cannot find training session: %w", err))
	}
	if status != "running" {
		return rollback(fmt.Errorf("training session is not running"))
	}
	var baselineFrameCount, baselineDistinctCANIDs int64
	if protocol == vehicleBaselineProtocolKey && finalStatus == "completed" {
		if err := tx.QueryRow("SELECT COUNT(*),COUNT(DISTINCT can_id) FROM can_frames WHERE capture_id = ? AND is_error = 0 AND is_remote = 0", captureID).Scan(&baselineFrameCount, &baselineDistinctCANIDs); err != nil {
			return rollback(fmt.Errorf("cannot verify baseline capture contents: %w", err))
		}
		if baselineFrameCount == 0 || baselineDistinctCANIDs == 0 {
			finalStatus = "failed"
			reason = "The baseline capture contained no CAN frames. No baseline was saved and other tests remain locked."
		}
	}
	if finalStatus == "completed" {
		var protocol, phaseStartedAt string
		var sequence int
		if err := tx.QueryRow("SELECT protocol FROM training_sessions WHERE id = ?", sessionID).Scan(&protocol); err != nil {
			return rollback(err)
		}
		definition, ok := trainingProtocols[protocol]
		if !ok {
			return rollback(fmt.Errorf("training protocol %q is unavailable", protocol))
		}
		if err := tx.QueryRow("SELECT sequence,started_at FROM training_phases WHERE training_session_id = ? AND ended_at IS NULL ORDER BY sequence DESC LIMIT 1", sessionID).Scan(&sequence, &phaseStartedAt); err != nil {
			return rollback(fmt.Errorf("cannot find active final training phase: %w", err))
		}
		if sequence < 1 || sequence > len(definition.Phases) {
			return rollback(fmt.Errorf("active training phase is invalid"))
		}
		if protocol == vehicleBaselineProtocolKey && sequence != len(definition.Phases) {
			return rollback(fmt.Errorf("the vehicle baseline cannot be saved until every ignition state and transition has been recorded"))
		}
		if err := elapsedCheck(sequence, phaseStartedAt, definition.Phases[sequence-1].DurationSeconds); err != nil {
			return rollback(err)
		}
	}
	var frameID int64
	if err := tx.QueryRow("SELECT COALESCE(MAX(id),0) FROM can_frames WHERE capture_id = ?", captureID).Scan(&frameID); err != nil {
		return rollback(err)
	}
	now := time.Now().UTC().Format(time.RFC3339Nano)
	var confirmedAt any
	if finalStatus == "completed" {
		confirmedAt = now
	}
	if _, err := tx.Exec("UPDATE training_phases SET ended_at = ?,confirmed_at = ?,end_frame_id = ? WHERE training_session_id = ? AND ended_at IS NULL", now, confirmedAt, frameID, sessionID); err != nil {
		return rollback(err)
	}
	var reasonValue any
	if reason != "" {
		reasonValue = reason
	}
	if _, err := tx.Exec("UPDATE training_sessions SET status = ?,ended_at = ?,error = ? WHERE id = ? AND status = 'running'", finalStatus, now, reasonValue, sessionID); err != nil {
		return rollback(err)
	}
	if protocol == vehicleBaselineProtocolKey && finalStatus == "completed" {
		if _, err := tx.Exec(`INSERT INTO vehicle_baselines
			(training_session_id,capture_id,network_id,interface,bitrate,started_at,completed_at,frame_count,distinct_can_ids)
			VALUES (?,?,?,?,?,?,?,?,?)`,
			sessionID, captureID, networkID, iface, bitrate, sessionStartedAt, now, baselineFrameCount, baselineDistinctCANIDs); err != nil {
			return rollback(fmt.Errorf("cannot save completed vehicle baseline: %w", err))
		}
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("cannot commit training completion: %w", err)
	}
	return nil
}

func recoverInterruptedTrainingSessions(db *sql.DB) error {
	rows, err := db.Query("SELECT id FROM training_sessions WHERE status = 'running' ORDER BY id")
	if err != nil {
		return fmt.Errorf("cannot find interrupted training sessions: %w", err)
	}
	var ids []int64
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			_ = rows.Close()
			return err
		}
		ids = append(ids, id)
	}
	rowsErr := rows.Err()
	closeErr := rows.Close()
	if rowsErr != nil {
		return rowsErr
	}
	if closeErr != nil {
		return closeErr
	}
	for _, id := range ids {
		if err := finishTrainingSession(db, id, "interrupted", "Application restarted before training was completed."); err != nil {
			return fmt.Errorf("cannot recover training session %d: %w", id, err)
		}
	}
	return nil
}

func (m *TrainingManager) Status() (*trainingSessionStatus, error) {
	var result trainingSessionStatus
	err := m.db.QueryRow("SELECT id,protocol,status,started_at,COALESCE(ended_at,''),capture_id,interface,COALESCE(bitrate,0),COALESCE(error,'') FROM training_sessions ORDER BY id DESC LIMIT 1").Scan(&result.ID, &result.Protocol, &result.Status, &result.StartedAt, &result.EndedAt, &result.CaptureID, &result.Interface, &result.Bitrate, &result.Error)
	if err == sql.ErrNoRows {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	definition, ok := trainingProtocols[result.Protocol]
	if ok {
		result.Title = definition.Title
		result.PhaseCount = len(definition.Phases)
	}
	if result.Status == "running" {
		var phase trainingPhaseStatus
		err := m.db.QueryRow("SELECT sequence,phase_key,label,instruction,started_at,start_frame_id FROM training_phases WHERE training_session_id = ? AND ended_at IS NULL ORDER BY sequence DESC LIMIT 1", result.ID).Scan(&phase.Sequence, &phase.Key, &phase.Label, &phase.Instruction, &phase.StartedAt, &phase.StartFrameID)
		if err == nil {
			result.PhaseIndex = phase.Sequence
			if definition, ok := trainingProtocols[result.Protocol]; ok && phase.Sequence > 0 && phase.Sequence <= len(definition.Phases) {
			phase.Kind = definition.Phases[phase.Sequence-1].Kind
			phase.DurationSeconds = definition.Phases[phase.Sequence-1].DurationSeconds
			if started, parseErr := time.Parse(time.RFC3339Nano, phase.StartedAt); parseErr == nil {
				remaining := m.phaseRemaining(result.ID, phase.Sequence, phase.DurationSeconds, started)
				if remaining > 0 {
					phase.RemainingMilliseconds = remaining.Milliseconds()
					if phase.RemainingMilliseconds == 0 {
						phase.RemainingMilliseconds = 1
					}
				}
			}
		}
		result.Phase = &phase
		} else if err != sql.ErrNoRows {
			return nil, err
		}
	}
	phases, err := loadTrainingPhaseResults(m.db, result.ID, result.CaptureID)
	if err != nil {
		return nil, err
	}
	result.Phases = phases
	seenIDs := make(map[string]bool)
	for _, phase := range phases {
		result.FramesSaved += phase.FramesSaved
		for _, canID := range phase.CANIDs {
			seenIDs[canID] = true
		}
	}
	result.DistinctCANIDs = len(seenIDs)
	return &result, nil
}

func loadTrainingPhaseResults(db *sql.DB, sessionID, captureID int64) ([]trainingPhaseResult, error) {
	rows, err := db.Query(`
		SELECT sequence,phase_key,label,started_at,COALESCE(ended_at,''),
		       start_frame_id,
		       COALESCE(end_frame_id,
		         (SELECT MAX(id) FROM can_frames WHERE capture_id = ?), start_frame_id)
		FROM training_phases
		WHERE training_session_id = ?
		ORDER BY sequence
	`, captureID, sessionID)
	if err != nil {
		return nil, err
	}
	type phaseBoundary struct {
		result trainingPhaseResult
		start  int64
		end    int64
	}
	var boundaries []phaseBoundary
	for rows.Next() {
		var item phaseBoundary
		if err := rows.Scan(&item.result.Sequence, &item.result.Key, &item.result.Label, &item.result.StartedAt, &item.result.EndedAt, &item.start, &item.end); err != nil {
			_ = rows.Close()
			return nil, err
		}
		boundaries = append(boundaries, item)
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return nil, err
	}
	if err := rows.Close(); err != nil {
		return nil, err
	}

	results := make([]trainingPhaseResult, 0, len(boundaries))
	for _, item := range boundaries {
		phase := item.result
		messageRows, err := db.Query(
			`SELECT can_id,COUNT(*),COUNT(DISTINCT hex(data))
			 FROM can_frames
			 WHERE capture_id = ? AND id > ? AND id <= ?
			 GROUP BY can_id ORDER BY can_id`,
			captureID, item.start, item.end,
		)
		if err != nil {
			return nil, err
		}
		for messageRows.Next() {
			var canID int
			var message trainingMessageResult
			if err := messageRows.Scan(&canID, &message.FramesSaved, &message.DistinctPayloads); err != nil {
				_ = messageRows.Close()
				return nil, err
			}
			message.CANID = fmt.Sprintf("0x%03X", canID)
			phase.CANIDs = append(phase.CANIDs, message.CANID)
			phase.Messages = append(phase.Messages, message)
		}
		if err := messageRows.Err(); err != nil {
			_ = messageRows.Close()
			return nil, err
		}
		if err := messageRows.Close(); err != nil {
			return nil, err
		}
		for _, message := range phase.Messages {
			phase.FramesSaved += message.FramesSaved
		}
		phase.DistinctCANIDs = len(phase.CANIDs)
		results = append(results, phase)
	}
	return results, nil
}
func (a *App) handleTrainingProtocol(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "GET required"})
		return
	}
	key := r.URL.Query().Get("key")
	protocol, ok := trainingProtocols[key]
	if !ok {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "Training exercise not found"})
		return
	}
	type phaseResponse struct {
		Label string `json:"label"`
		Instruction string `json:"instruction"`
		Kind string `json:"kind"`
		DurationSeconds int `json:"duration_seconds"`
	}
	phases := make([]phaseResponse, 0, len(protocol.Phases))
	for _, phase := range protocol.Phases {
		phases = append(phases, phaseResponse{Label: phase.Label, Instruction: phase.Instruction, Kind: phase.Kind, DurationSeconds: phase.DurationSeconds})
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"key": protocol.Key, "title": protocol.Title,
		"description": protocol.Description, "phases": phases,
	})
}

func (a *App) handleTrainingStatus(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "GET required"})
		return
	}
	if a.training == nil {
		writeJSON(w, http.StatusOK, map[string]any{"session": nil})
		return
	}
	status, err := a.training.Status()
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	baseline, err := latestVehicleBaseline(a.db)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "Cannot read vehicle baseline status: " + err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"session": status, "baseline_recorded": baseline != nil, "baseline": baseline})
}

func (a *App) handleTrainingStart(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "POST required"})
		return
	}
	if a.training == nil || a.capture == nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "Guided training is unavailable"})
		return
	}
	var request trainingStartRequest
	r.Body = http.MaxBytesReader(w, r.Body, 1024)
	if err := json.NewDecoder(r.Body).Decode(&request); err != nil && err != io.EOF {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "Invalid training start request"})
		return
	}
	if _, ok := trainingProtocols[request.Protocol]; !ok {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "Select a valid training exercise"})
		return
	}
	if err := trainingPrerequisiteError(request.Protocol); err != nil {
		writeJSON(w, http.StatusForbidden, map[string]string{"error": err.Error()})
		return
	}
	if request.Protocol != vehicleBaselineProtocolKey {
		recorded, err := vehicleBaselineRecorded(a.db)
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "Cannot verify vehicle baseline: " + err.Error()})
			return
		}
		if !recorded {
			writeJSON(w, http.StatusForbidden, map[string]string{"error": "Complete and save the vehicle background baseline before starting any other test."})
			return
		}
	}
	if request.Bitrate != 125000 && request.Bitrate != 500000 {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "Select either 125000 or 500000 bit/s"})
		return
	}
	canControlMutex.Lock()
	defer canControlMutex.Unlock()
	if a.capture.hasActiveSession() {
		writeJSON(w, http.StatusConflict, map[string]string{"error": "Stop the existing capture before starting guided training"})
		return
	}
	source, err := selectedCaptureSource()
	if err != nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": err.Error()})
		return
	}
	if source.networkType != "physical" || source.interfaceName != "can0" {
		writeJSON(w, http.StatusForbidden, map[string]string{"error": "Guided vehicle training is available only in verified VAN mode"})
		return
	}
	if err := requireVANMode(); err != nil {
		writeJSON(w, http.StatusForbidden, map[string]string{"error": err.Error()})
		return
	}
	if err := prepareManagedCaptureSource(source, request.Bitrate); err != nil {
		writeJSON(w, http.StatusConflict, map[string]string{"error": err.Error()})
		return
	}
	if err := a.capture.start(); err != nil {
		_, _ = canCommand("link", "set", "can0", "down")
		writeJSON(w, http.StatusConflict, map[string]string{"error": err.Error()})
		return
	}
	captureID := a.capture.getStatus().CaptureID
	sessionID, err := createTrainingSession(a.db, request.Protocol, captureID)
	if err != nil {
		_ = a.capture.stopAndWait()
		writeJSON(w, http.StatusConflict, map[string]string{"error": err.Error()})
		return
	}
	a.training.setPhaseClock(sessionID, 1, time.Now())
	status, err := a.training.Status()
	if err != nil {
		_ = a.capture.stopAndWait()
		_ = finishTrainingSession(a.db, sessionID, "failed", err.Error())
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"success": true, "message": "Guided training started. CAN capture is receive-only.", "session": status})
}

func (a *App) handleTrainingAdvance(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "POST required"})
		return
	}
	if a.training == nil || a.capture == nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "Guided training is unavailable"})
		return
	}
	var request trainingActionRequest
	r.Body = http.MaxBytesReader(w, r.Body, 1024)
	if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "Invalid training action"})
		return
	}
	a.training.mu.Lock()
	defer a.training.mu.Unlock()
	var captureID int64
	var status string
	if err := a.db.QueryRow("SELECT capture_id,status FROM training_sessions WHERE id = ?", request.SessionID).Scan(&captureID, &status); err != nil {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "Training session not found"})
		return
	}
	captureStatus := a.capture.getStatus()
	if status != "running" || !captureStatus.Running || captureStatus.CaptureID != captureID {
		writeJSON(w, http.StatusConflict, map[string]string{"error": "The training capture is no longer running. Finish or abandon this session."})
		return
	}
	if err := a.training.advancePhase(request.SessionID); err != nil {
		writeJSON(w, http.StatusConflict, map[string]string{"error": err.Error()})
		return
	}
	result, err := a.training.Status()
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"success": true, "session": result})
}

func (a *App) handleTrainingFinish(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "POST required"})
		return
	}
	if a.training == nil || a.capture == nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "Guided training is unavailable"})
		return
	}
	var request trainingActionRequest
	r.Body = http.MaxBytesReader(w, r.Body, 1024)
	if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "Invalid training action"})
		return
	}
	canControlMutex.Lock()
	defer canControlMutex.Unlock()
	a.training.mu.Lock()
	defer a.training.mu.Unlock()
	var captureID int64
	var status, protocol string
	if err := a.db.QueryRow("SELECT capture_id,status,protocol FROM training_sessions WHERE id = ?", request.SessionID).Scan(&captureID, &status, &protocol); err != nil {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "Training session not found"})
		return
	}
	if status != "running" {
		writeJSON(w, http.StatusConflict, map[string]string{"error": "Training session is not running"})
		return
	}
	if protocol == vehicleBaselineProtocolKey && !request.Aborted {
		definition := trainingProtocols[vehicleBaselineProtocolKey]
		var sequence int
		var phaseStartedAt string
		if err := a.db.QueryRow("SELECT sequence,started_at FROM training_phases WHERE training_session_id = ? AND ended_at IS NULL ORDER BY sequence DESC LIMIT 1", request.SessionID).Scan(&sequence, &phaseStartedAt); err != nil {
			writeJSON(w, http.StatusConflict, map[string]string{"error": "Cannot verify the final vehicle baseline phase"})
			return
		}
		if sequence != len(definition.Phases) {
			writeJSON(w, http.StatusConflict, map[string]string{"error": "The vehicle baseline must record every ignition state and transition before it can be completed. The recording is still running."})
			return
		}
		if err := a.training.requirePhaseElapsed(request.SessionID, sequence, phaseStartedAt, definition.Phases[sequence-1].DurationSeconds); err != nil {
			writeJSON(w, http.StatusConflict, map[string]string{"error": err.Error()})
			return
		}
	}
	captureStatus := a.capture.getStatus()
	if a.capture.hasActiveSession() {
		if captureStatus.CaptureID != captureID {
			writeJSON(w, http.StatusConflict, map[string]string{"error": "A different capture is active; training was not stopped"})
			return
		}
		if err := a.capture.stopAndWait(); err != nil {
			writeJSON(w, http.StatusConflict, map[string]string{"error": err.Error()})
			return
		}
	}
	finalStatus := "completed"
	reason := ""
	if request.Aborted {
		finalStatus = "aborted"
	}
	captureStatus = a.capture.getStatus()
	if captureStatus.CaptureID == captureID && captureStatus.Error != "" {
		finalStatus = "failed"
		reason = captureStatus.Error
	}
	if err := a.training.finishSession(request.SessionID, finalStatus, reason); err != nil {
		writeJSON(w, http.StatusConflict, map[string]string{"error": err.Error()})
		return
	}
	var analysisRunID int64
	analysisStarted := false
	var analysisMessage string
	if finalStatus == "completed" && a.analysis != nil {
		if runID, analysisErr := a.analysis.Start(); analysisErr == nil {
			analysisRunID = runID
			analysisStarted = true
			analysisMessage = "Stored CAN evidence is being reanalysed automatically."
		} else {
			analysisMessage = "Training was saved; automatic analysis could not start: " + analysisErr.Error()
		}
	}
	result, err := a.training.Status()
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"success": true,
		"session": result,
		"analysis_started": analysisStarted,
		"analysis_run_id": analysisRunID,
		"analysis_message": analysisMessage,
	})
}
