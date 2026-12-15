const fs = require('node:fs');
const assert = require('node:assert/strict');
const vm = require('node:vm');

const main = fs.readFileSync('main.go', 'utf8');
const sessions = fs.readFileSync('activity_sessions.go', 'utf8');
const grid = fs.readFileSync('activity_grid.go', 'utf8');
const gridFields = fs.readFileSync('activity_grid_fields.go', 'utf8');
const recovery = fs.readFileSync('session.go', 'utf8');
const capture = fs.readFileSync('capture.go', 'utf8');
const bitrateDiscovery = fs.readFileSync('bitrate_discovery.go', 'utf8');
const receiver = fs.readFileSync('receiver.go', 'utf8');
const exporter = fs.readFileSync('scripts/export-dataset.sh', 'utf8');

function requireText(source, text, description) {
  assert.ok(source.includes(text), `Missing UI/API contract: ${description}`);
}

requireText(main, 'let manualActivityRequestID = 0;', 'activity request generation counter');
requireText(main, 'id="manual-analysis-mode-control"', 'session analysis mode is selected before start');
requireText(main, 'manualSelectedSessionStartFrameID=current?Number(current.start_frame_id)||1:1;', 'grid session resume honours its original frame boundary');
requireText(main, 'start_frame_id:manualSelectedSessionStartFrameID', 'resumed grid does not replay pre-session CAN frames');
requireText(main, 'manualJSON("/api/activity-preferences"', 'remembered activity mode preference is persisted');
requireText(main, 'id="manual-grid-label-toggle"', 'labelled and compact CAN grid toggle exists');
requireText(main, 'setInterval(pollManualGrid,250)', 'live grid polls at 250ms while active');
const gridPollSource=main.slice(main.indexOf('async function pollManualGrid'),main.indexOf('function startManualGrid'));
assert.ok(!gridPollSource.includes('showManualGridMessage('), 'routine grid polling must not rebuild the open frame inspector');
requireText(main, 'if(!manualSelectedMessageKey)renderManualActivity();', 'routine control polling preserves the open frame inspector');
requireText(main, 'async function pollManualGrid(allowDuringFilter=false)', 'filter actions can explicitly request a synchronised grid refresh');
requireText(main, 'manualGridFilterBusy&&!allowDuringFilter', 'ordinary polling remains paused while a filter is being applied');
requireText(main, 'await pollManualGrid(true);', 'filter action refreshes the grid despite its own busy guard');
requireText(main, 'after_frame_id=', 'live grid requests only frames after its incremental cursor');
requireText(main, 'manualJSON("/api/activity-sessions/grid/message?', 'selected grid IDs open targeted byte/bit detail');
requireText(main, 'manualJSON("/api/activity-sessions/grid/field-filter"', 'individual bytes and bits can be hidden and unhidden');
requireText(main, 'filter.status===\"reactivated\"', 'automatically reactivated fields remain visually active in the compact bit grid');
requireText(main, 'if(byteFilter&&byteFilter.status==="hidden")row.classList.add("field-collapsed")', 'hidden bytes remain visually collapsed in the detail view');
requireText(main, 'cell.classList.toggle("field-collapsed"', 'hidden bits remain visibly marked in the compact bit grid');
requireText(grid, "activity_grid_field_filters WHERE session_id=? AND status='hidden'", 'hidden fields are checked during incremental live frame processing');
requireText(gridFields, 'addStableGridFieldFilters', 'Hide Repeating hides stable fields rather than entire CAN IDs');
requireText(gridFields, 'resetReactivatedGridFields', 'clearing activity establishes a fresh field baseline');
requireText(gridFields, 'convertLegacyGridIDFiltersToFields', 'legacy whole-ID exclusions are converted to monitored fields');
requireText(main, 'Name this CAN message', 'grid message can be manually registered as a discovery');
requireText(main, "bitLength===8?'byte':'bit'", 'individual bytes and bits can be registered through the signal definition editor');
requireText(main, "bitLength===8?'byte':'bit'", 'individual bits can be registered with the signal definition editor');
requireText(grid, 'activity_grid_session_state', 'session-wide clear-to-now boundary is persisted');
requireText(main, 'const current=active||(preferred?sessions.find(item=>Number(item.id)===preferred):null)||null;', 'workspace resumes only active or explicitly retained session');
requireText(main, 'manualCurrentSessionMode===\'grid\'?(startManualGrid(data.session),true):await loadManualActivity(true)', 'start session opens only its selected analysis mode');
requireText(main, 'if(manualCurrentSessionMode===\'grid\'){await pollManualGrid();', 'end session retains the correct analysis workspace');
requireText(sessions, 'ORDER BY id DESC', 'session API returns newest session first');
requireText(main, 'requestID!==manualActivityRequestID||sessionID!==manualSelectedSessionID', 'stale activity response guard');
requireText(main, "if(!sessionID){", 'empty session selection handling');
requireText(main, "setText('manual-session-summary','Choose a session to inspect raw CAN activity.')", 'empty session summary reset');
requireText(main, "save.disabled=!canAnnotate", 'message/field discovery disabled during active session');
requireText(main, 'markByte.disabled=!canAnnotate||activeNoise.has(byteKey)', 'byte exclusion disabled during active session');
requireText(main, 'markBit.disabled=!canAnnotate||activeNoise.has(bitKey)', 'bit exclusion disabled during active session');
requireText(main, "manualSelectedSessionID===manualActiveSessionID", 'end button tied to selected active session');
requireText(main, 'body:JSON.stringify({session_id:sessionID})', 'end request includes exact session ID');
requireText(main, "manualJSON('/api/activity-sessions/activity/reset'", 'activity reset uses its dedicated endpoint');
requireText(main, "bulkButton.textContent='Exclude baseline'", 'activity baseline control has clear semantics');
requireText(main, 'payload.baseline_applied&&bit.baseline_changed', 'baseline comparisons reveal changed bits');
requireText(main, "refresh().then(()=>loadActivityPreferences()).then(()=>refreshManualSessions())", 'status and activity preferences load before the selected network session workspace');
requireText(main, 'id="manual-network-select"', 'Signal Activity exposes a CAN network selector');
requireText(main, 'id="ms-bitrate-discover"', 'overview exposes passive MS-CAN bitrate discovery');
requireText(main, "window.confirm('Confirm the vehicle is stationary", 'bitrate discovery requires explicit stationary-vehicle confirmation');
requireText(main, "fetch('/api/can/ms-bitrate-discovery'", 'overview control calls the passive MS-CAN discovery endpoint');
requireText(main, 'mux.HandleFunc("/api/can/ms-bitrate-discovery", app.handleMSCANBitrateDiscovery)', 'passive MS-CAN discovery endpoint is registered');
requireText(main, 'id="ms-bitrate-confirm"', 'detected MS-CAN bitrate requires an explicit confirmation control');
requireText(main, "fetch('/api/can/ms-bitrate-discovery'", 'passive MS-CAN discovery is requested from the UI');
requireText(main, "manualJSON('/api/can/ms-bitrate'", 'confirmed MS-CAN bitrate is sent to the configuration endpoint');
requireText(main, 'mux.HandleFunc("/api/can/ms-bitrate", app.handleMSCANConfiguration)', 'MS-CAN configuration endpoint is registered');
requireText(bitrateDiscovery, 'saveMSCANCandidate(a.db, result.DetectedBitrate)', 'only successful passive candidates are persisted');
const mscanConfig=fs.readFileSync('mscan_config.go','utf8');
requireText(mscanConfig, 'msCANConfirmedBitratePreference', 'confirmed MS-CAN bitrate is stored persistently');
requireText(mscanConfig, 'candidateText != strconv.Itoa(request.Bitrate)', 'confirmation must match the latest detected candidate');
requireText(receiver, 'canDetailsAreSafeAtBitrate(details, source.bitrate)', 'MS-CAN remains listen-only when automatically configured');
requireText(bitrateDiscovery, '"listen-only", "on"', 'both candidate bitrate probes are configured listen-only');
requireText(bitrateDiscovery, 'candump", "-L", interfaceName', 'bitrate discovery only listens to received CAN frames');
requireText(bitrateDiscovery, 'assessPassiveBitrateProbes', 'bitrate is assessed from both passive candidate tests');
requireText(bitrateDiscovery, 'InterfaceLeftDown: true', 'discovery reports the required final interface state');
requireText(bitrateDiscovery, 'Both rates produced sufficient valid frames', 'ambiguous bitrate results are not accepted');
requireText(bitrateDiscovery, 'canControlMutex.Lock()', 'bitrate discovery is serialised with the receiver supervisor');
requireText(main, 'interface:manualSelectedNetwork', 'activity session start is bound to the selected CAN network');
requireText(main, "s.capture_interface_exists", 'dashboard uses selected capture interface');
requireText(main, "s.capture_interface_state", 'dashboard reports selected capture interface state');
requireText(main, "className='message-inspector-popover'", 'selected message opens in a popover');
requireText(main, 'is-bit-flashing', 'live bit transitions have a blue flash state');
requireText(main, 'mscan-grid-item', 'MS-CAN activity tiles have a distinct network class');
requireText(main, '@keyframes mscan-aqua-flash', 'MS-CAN live activity flashes teal/aquamarine');
requireText(main, 'grid-squircle bit-grid-cell', 'frame inspector renders compact square bit cells');
requireText(main, 'is-bit-active', 'active bits use a persistent blue highlight');
requireText(main, 'refreshManualGridBitCells();', 'live polling refreshes bit cells without rebuilding the open inspector');
requireText(main, 'querySelectorAll(".bit-grid-cell")', 'live bit refresh updates existing cells in place');
requireText(main, 'aria-current', 'accessible primary navigation state');
requireText(main, 'prefers-reduced-motion:reduce', 'reduced-motion accessibility support');
requireText(main, 'scroll-behavior:auto!important', 'reduced-motion scroll behaviour');
if (main.includes('scroll-behaviour')) throw new Error('Invalid CSS spelling in reduced-motion rules');
requireText(main, "Session #'+createdSessionID+' started, but the session list could not be refreshed", 'start success separated from follow-up refresh failure');

const htmlIDs=new Set([...main.matchAll(/\bid="([^"]+)"/g)].map(match=>match[1]));
const domReferences=[
  ...[...main.matchAll(/\$\('([^']+)'/g)].map(match=>match[1]),
  ...[...main.matchAll(/setText\('([^']+)'/g)].map(match=>match[1])
];
for(const id of domReferences)assert.ok(htmlIDs.has(id), 'JavaScript references missing HTML id: '+id);

const viewTargets=[...main.matchAll(/data-view="([^"]+)"/g)].map(match=>match[1]);
for(const view of viewTargets)assert.ok(htmlIDs.has(view), 'Navigation target has no section: '+view);

const registeredRoutes=new Set([...main.matchAll(/mux\.HandleFunc\("([^"]+)"/g)].map(match=>match[1]));
const requestedRoutes=[
  ...[...main.matchAll(/fetch\('([^']+)'/g)].map(match=>match[1]),
  ...[...main.matchAll(/manualJSON\('([^']+)'/g)].map(match=>match[1])
].map(route=>route.split('?')[0]);
for(const route of requestedRoutes)assert.ok(registeredRoutes.has(route), 'Frontend calls unregistered API route: '+route);


requireText(sessions, 'SessionID int64 `json:"session_id"`', 'end endpoint request contract');
requireText(sessions, 'activity_start_frame_id', 'session API exposes the separate live display boundary');
requireText(sessions, 'WHERE id = ? AND status = \'active\'', 'end endpoint only closes requested active session');
requireText(sessions, 'no session was ended', 'mismatched session is rejected without side effects');

requireText(capture, 'catalogueUpdatesDisabled', 'derived catalogue failures do not stop raw capture');
requireText(capture, 'captureMetadataUpdatesDisabled', 'capture metadata failures do not roll back raw capture');
requireText(recovery, 'frame_count = (SELECT COUNT(*) FROM can_frames WHERE capture_id = captures.id)', 'interrupted capture frame counts are reconciled');

requireText(capture, 'raw frames were retained', 'raw-frame retention warning on catalogue failure');
requireText(capture, 'frame.canID&0x20000000', 'SocketCAN error-frame flag detection');
requireText(capture, 'frame.error', 'SocketCAN error-frame storage and catalogue exclusion');
requireText(capture, 'errorFrame', 'raw CAN error flag persisted to SQLite');

requireText(exporter, 'SOURCE_DB=', 'exporter reads the configured live database');
requireText(exporter, '.backup', 'exporter creates a consistent SQLite snapshot');
assert.ok(!exporter.includes('A capture is still running. Stop it before exporting.'), 'export must not require stopping the automatic receiver');
for (const column of ['signal_type','signed','value_map','scale','offset','unit','minimum','maximum','confidence','status'])
  requireText(exporter, column, 'signal definition export includes '+column);
for (const filename of [
  'schema-versions.csv','activity-sessions.csv','activity-background-noise.csv',
  'manual-message-discoveries.csv','manual-field-discoveries.csv',
  'activity-grid-message-stats.csv','activity-grid-filters.csv','activity-grid-field-filters.csv','activity-grid-session-state.csv','app-preferences.csv',
  'training-sessions.csv','training-phases.csv','vehicle-baselines.csv',
  'bitrate-sweeps.csv','bitrate-sweep-results.csv',
  'signal-context-observations.csv','legacy-signal-activity-hidden.csv',
  'legacy-signal-activity-background-noise.csv'
]) requireText(exporter, filename, 'export includes '+filename);



requireText(main.slice(main.indexOf('function addFieldDiscoveryEditor'), main.indexOf('function manualNoiseIdentity')),
  'signal_type:type.value', 'field editor stores signal type');
requireText(main, 'Registered signal definitions', 'saved signal definitions are displayed with live decoded values');
requireText(main, 'manualSignalDisplay(definition,selected)', 'saved definitions decode live signal values');
requireText(main, 'value_map:labels', 'enumerated and boolean value labels are persisted');
requireText(main, 'bit_length:Number(length.value)', 'multi-bit signal lengths can be registered');
requireText(main, 'scale:Number(scale.value)', 'physical scaling is persisted');
requireText(main, 'unit:unit.value', 'signal units are persisted');
requireText(main, "bitLength===8?'byte':'bit'", 'bit-level definitions can be opened directly from the bit cell');
requireText(main, "confidence '+Math.round(Number(item.confidence||0)*100)+'%", 'saved confidence is shown in the discovery catalogue');
requireText(main, "addFieldDiscoveryEditor(container,item,startBit,bitLength)", 'grid view opens the full signal definition editor');

// Execute the real page script against a small DOM/API harness. This catches
// runtime reference errors that a JavaScript syntax check cannot detect.
class FakeElement {
  constructor(tag='div', id='') {
    this.tagName=tag; this.id=id; this.children=[]; this.listeners={};
    this.dataset={}; this.style={}; this.classList={toggle(){},add(){},remove(){}};
    this.disabled=false; this.hidden=false; this.value=''; this._text='';
  }
  set textContent(value) { this._text=String(value); this.children=[]; }
  get textContent() { return this._text; }
  append(...items) { for (const item of items) if (item) this.children.push(item); }
  appendChild(item) { this.append(item); return item; }
  replaceChildren(...items) { this.children=[]; this._text=''; this.append(...items); }
  addEventListener(type, callback) { this.listeners[type]=callback; }
  setAttribute(name, value) { this[name]=String(value); }
}
const elements=new Map();
const getElement=id=>{
  if(!elements.has(id))elements.set(id,new FakeElement('div',id));
  return elements.get(id);
};
const navButtons=['dashboard','signal-activity','discoveries'].map(view=>{
  const item=new FakeElement('button');item.dataset.view=view;return item;
});
const sections=['dashboard','signal-activity','discoveries'].map(id=>getElement(id));
const document={
  getElementById:getElement,
  createElement:tag=>new FakeElement(tag),
  querySelectorAll:selector=>selector==='nav [data-view]'?navButtons:
    selector==='main > section'?sections:[]
};
const bitSamples=Array.from({length:8},(_,index)=>({
  start_bit:index,transitions:index===0?1:0,zero_count:1,one_count:1,
  samples:2,first_value:0,last_value:index===0?1:0
}));
let delaySessionOne=false;
const apiData={
  '/api/status':{
    network_type:'virtual',capture_interface:'vcan0',capture_interface_exists:true,
    capture_interface_up:true,capture_interface_state:'up',adapter_connected:true,
    database_frames:2,database_captures:1,database_messages:1,receiver_running:true,
    server_time:'2026-12-11T12:00:00Z',interface_exists:false,interface_state:'Not present'
  },
  '/api/activity-preferences':{default_mode:'control'},
  '/api/activity-sessions':{sessions:[{id:1,status:'active',analysis_mode:'control',interface:'vcan0',started_at:'2026-12-11T12:00:00Z'}]},
  '/api/activity-sessions/activity?session_id=1':{
    session:{id:1,status:'active'},frame_count:2,measurement_only:true,
    messages:[{network_id:1,can_id:291,can_id_hex:'0x123',extended:false,frames:2,
      bytes:[{index:0,start_bit:0,bit_length:8,samples:2,changes:1,unique_values:2,
        bits:bitSamples}]}]
  },
  '/api/activity-sessions/activity?session_id=2':{
    session:{id:2,status:'completed'},frame_count:2,measurement_only:true,
    messages:[{network_id:1,can_id:292,can_id_hex:'0x124',extended:false,frames:2,
      bytes:[{index:0,start_bit:0,bit_length:8,samples:2,changes:1,unique_values:2,
        bits:bitSamples}]}]
  },
  '/api/activity-sessions/background-noise':{background_noise:[]},
  '/api/discoveries/manual-messages':{discoveries:[]},
  '/api/discoveries/manual-fields':{discoveries:[]}
};
const fakeFetch=async url=>{
  if(delaySessionOne&&String(url)==='/api/activity-sessions/activity?session_id=1')
    await new Promise(resolve=>setTimeout(resolve,25));
  const data=apiData[String(url)];
  if(!data)throw new Error('Unexpected test API request: '+url);
  return {ok:true,json:async()=>data};
};
const scriptMatch=main.match(/<script>\s*([\s\S]*?)\s*<\/script>/);
assert.ok(scriptMatch,'Could not extract the page JavaScript');
const context={document,fetch:fakeFetch,setInterval(){},console,Date};
vm.runInNewContext(scriptMatch[1],context,{timeout:2000});
const wait=()=>new Promise(resolve=>setTimeout(resolve,0));
(async()=>{
  await wait(); await wait();
  assert.equal(getElement('manual-session-end').disabled,false,'selected active session should be endable');
  assert.equal(getElement('manual-session-start').disabled,true,'a second session must not be startable');
  assert.ok(getElement('manual-activity-list').children.length>0,'activity should render without runtime errors');
  const workspace=getElement('manual-activity-list').children[0];
  assert.equal(workspace.dataset.mobileState,'list','mobile activity should start in message-list view');
  const messageList=workspace.children[0].children[1];
  assert.equal(messageList.children.length,1,'message browser should render the available CAN message');
  messageList.children[0].listeners.click();
  assert.equal(getElement('manual-activity-list').children[0].dataset.mobileState,'list','message list remains visible behind the popover');
  assert.equal(getElement('manual-activity-list').children.length,2,'selecting a message should add a popover');
  const messageSearch=getElement('manual-message-search');
  messageSearch.value='0x999';messageSearch.listeners.input({target:messageSearch});
  assert.equal(getElement('manual-activity-list').children.length,1,'a search that excludes the selected message should close the popover');
  messageSearch.value='';messageSearch.listeners.input({target:messageSearch});
  getElement('manual-activity-list').children[0].children[0].children[1].children[0].listeners.click();
  const editorButtons=[];
  const visit=node=>{for(const child of node.children){if(child.textContent==='Define this byte'||child.textContent==='Define this bit')editorButtons.push(child);visit(child);}};
  visit(getElement('manual-activity-list'));
  assert.ok(editorButtons.length>0,'active fields should render their naming controls');
  assert.ok(editorButtons.every(button=>button.disabled),'naming controls must be disabled while recording');
  const activePopover=getElement('manual-activity-list').children[1];
  const activeInspector=activePopover.children[0];
  activeInspector.children[0].children[1].listeners.click();
  assert.equal(getElement('manual-activity-list').children.length,1,'popover close control should return to the message browser');
  assert.ok(!htmlIDs.has('manual-session-select'),'session history selector must not be present in the single-session workspace');
  assert.ok(getElement('manual-session-status').textContent.includes('Showing session #1'),'current active session should load into the workspace');
  console.log('Manual activity browser runtime checks passed.');
  console.log('Manual activity UI/API and raw-data safety contract checks passed.');
})().catch(error=>{console.error(error);process.exitCode=1;});
