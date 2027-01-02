const fs = require('node:fs');
const assert = require('node:assert/strict');
const vm = require('node:vm');

const main = fs.readFileSync('main.go', 'utf8');
assert.ok(main.includes('id="research-task-bell"'),'Global task notification bell');
assert.ok(main.includes('id="research-task-badge"'),'Global pending-task count');
assert.ok(!main.includes('id="research-user-title"'),'Duplicate user workboard removed');
const taskCountSource=main.match(/function researchTaskCounts\(s,battery,fuel\)\{[\s\S]*?\n\}/);
assert.ok(taskCountSource,'Task count logic exists');
const countTasks=vm.runInNewContext('('+taskCountSource[0]+')');
assert.equal(countTasks({observations:[{}],experiments:[{id:1,completed:true},{id:2},{id:3}],active_run:{candidate_id:3},validation_candidates:[{registered:true},{registered:false,validation:{eligible:false}},{registered:false,validation:{eligible:true}}]}).total,4,'Only unresolved actionable tasks are counted');
assert.equal(countTasks({}).total,0,'Empty inbox has no badge');
assert.equal(countTasks({},{completed:false,running:false}).total,1,'Pending battery diagnostic counts as one task');
assert.equal(countTasks({},{completed:false,running:true}).total,0,'Running battery diagnostic is not pending');
assert.equal(countTasks({},{completed:true,running:false}).total,0,'Completed battery diagnostic is not pending');
assert.equal(countTasks({},null).total,0,'Unavailable battery status does not fabricate a task');
assert.equal(countTasks({},null,{needsStart:true}).total,1,'First fuel calibration is actionable');
assert.equal(countTasks({},null,{pending:true}).total,1,'Fuel receipt required');
assert.equal(countTasks({},null,{pending:false,needsStart:false}).total,0,'Monitoring or completed fuel calibration does not inflate badge');
assert.ok(main.indexOf('id="fuel-calibration-panel"')>main.indexOf('id="research-page-inbox"')&&main.indexOf('id="fuel-calibration-panel"')<main.indexOf('id="research-page-evidence"'),'Fuel controls are in Your tasks');

const settingsHTML=fs.readFileSync('web/network-settings.html','utf8');
assert.equal((settingsHTML.match(/id="ota-progress"/g)||[]).length,1,'One shared update progress bar');
assert.equal((settingsHTML.match(/id="ota-check"/g)||[]).length,1,'Persistent update check button');
assert.ok(/<details id="ota-release-notes" hidden/.test(settingsHTML),'Release notes collapsed by default');
assert.ok(!/<details id="ota-release-notes"[^>]*\bopen\b/.test(settingsHTML),'Release notes not forced open');
for(const section of ['ai','notifications','gauges','can','calibration'])assert.ok(settingsHTML.includes('/?preferences='+section),'Central settings link '+section);
assert.ok(main.includes('id="app-preferences"'),'Shared settings preference view');
assert.ok(!settingsHTML.includes('id="ota-download-progress"')&&!settingsHTML.includes('id="ota-install-progress"'),'Separate progress bars removed');
assert.ok(!settingsHTML.includes('<summary>Build details</summary>'),'Build details removed');
assert.ok(settingsHTML.includes("button.hidden=id==='ota-check'?false:button.disabled"),'Check button remains visible even when disabled');
const settingsIDs=new Set([...settingsHTML.matchAll(/\bid="([^"]+)"/g)].map(x=>x[1]));
for(const match of settingsHTML.matchAll(/\$\('([^']+)'\)/g))assert.ok(settingsIDs.has(match[1]),'Missing settings control: '+match[1]);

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
requireText(main, 'state.cursor=Math.max(0,Number(session.start_frame_id||session.startFrameID||1)-1);', 'each network resumes from its own original frame boundary');
requireText(main, 'after_frame_id="+state.cursor', 'each grid requests only frames after its own incremental cursor');
requireText(main, 'manualJSON("/api/activity-preferences"', 'remembered activity mode preference is persisted');
requireText(main, 'id="manual-grid-label-toggle"', 'labelled and compact CAN grid toggle exists');
requireText(main, 'setInterval(()=>pollManualGrid(network),250)', 'each live network grid polls independently at 250ms');
const gridPollSource=main.slice(main.indexOf('async function pollManualGrid'),main.indexOf('function startManualGrid'));
assert.ok(!gridPollSource.includes('showManualGridMessage('), 'routine grid polling must not rebuild the open frame inspector');
requireText(main, 'if(!manualSelectedMessageKey)renderManualActivity();', 'routine control polling preserves the open frame inspector');
requireText(main, 'async function pollManualGrid(network,allowDuringFilter=false)', 'each network has its own live grid poller');
requireText(main, 'manualGridFilterBusy&&!allowDuringFilter', 'ordinary polling remains paused while a filter is being applied');
requireText(main, 'await pollManualGrid(network,true);', 'filter action refreshes only its own network grid');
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
requireText(main, 'const networkSessions=sessions.filter(item=>item.interface===network);', 'each network independently selects its own activity session');


requireText(sessions, 'ORDER BY id DESC', 'session API returns newest session first');
requireText(main, 'requestID!==manualActivityRequestID||sessionID!==manualSelectedSessionID', 'stale activity response guard');
requireText(main, "if(!sessionID){", 'empty session selection handling');
requireText(main, "setText('manual-session-summary','Choose a session to inspect raw CAN activity.')", 'empty session summary reset');
requireText(main, "save.disabled=!canAnnotate", 'message/field discovery disabled during active session');
requireText(main, 'markByte.disabled=!canAnnotate||activeNoise.has(byteKey)', 'byte exclusion disabled during active session');
requireText(main, 'markBit.disabled=!canAnnotate||activeNoise.has(bitKey)', 'bit exclusion disabled during active session');

requireText(main, 'body:JSON.stringify({session_id:state.sessionID})', 'each end request includes its exact network session ID');
requireText(main, "manualJSON('/api/activity-sessions/activity/reset'", 'activity reset uses its dedicated endpoint');
requireText(main, "bulkButton.textContent='Exclude baseline'", 'activity baseline control has clear semantics');
requireText(main, 'payload.baseline_applied&&bit.baseline_changed', 'baseline comparisons reveal changed bits');
requireText(main, "refresh().then(()=>loadActivityPreferences()).then(()=>refreshManualSessions())", 'status and activity preferences load before the selected network session workspace');
assert.ok(!main.includes('id="manual-network-select"'), 'simultaneous view must not require an exclusive network selector');
requireText(main, 'id="manual-grid-can0"', 'HS-CAN has its own live grid');
requireText(main, 'id="manual-grid-can1"', 'MS-CAN has its own live grid');
requireText(main, 'manualGridStates = {', 'each CAN network has independent session, cursor, messages and polling state');
requireText(main, 'showManualGridMessage(item,network)', 'message inspector is bound to the network whose grid was selected');
requireText(main, 'manualGridInspectorRequest', 'message inspector invalidates stale asynchronous responses');
requireText(main, 'requestToken!==manualGridInspectorRequest', 'message inspector checks request generation before rendering');
requireText(main, 'network!==manualGridInspectorNetwork', 'message inspector rejects responses from a previously selected network');

requireText(main, "status.network_type==='physical'?['can0','can1']:['vcan0']", 'VAN starts both physical networks and HOME keeps its virtual network');
requireText(main, 'mux.HandleFunc("/api/can/ms-bitrate", app.handleMSCANConfiguration)', 'MS-CAN configuration endpoint is registered');
requireText(bitrateDiscovery, 'saveMSCANCandidate(a.db, result.DetectedBitrate)', 'only successful passive candidates are persisted');
assert.ok(!main.includes('id="ms-bitrate-discover"'), 'retired bitrate discovery UI stays removed');
requireText(main, 'href="/settings"', 'network settings cog is available');
requireText(main, 'mux.HandleFunc("/api/network/manage", app.handleNetworkManagement)', 'network management endpoint registered');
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
requireText(main, 'interface:network', 'activity session start is bound to each automatic network');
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
requireText(main, "Started '+started.map(labels).join(' and ')", 'start feedback reports which independent networks were started');

const htmlIDs=new Set([...main.matchAll(/\bid="([^"]+)"/g)].map(match=>match[1]));
const domReferences=[
  ...[...main.matchAll(/\$\('([^']+)'/g)].map(match=>match[1]),
  ...[...main.matchAll(/setText\('([^']+)'/g)].map(match=>match[1])
];
const dynamicIDGroups = {
  'park-sim-': [0,1,2,3].map(i=>'park-sim-'+i),
  'park-distance-': [0,1,2,3].map(i=>'park-distance-'+i),
  'park-raw-': [0,1,2,3].map(i=>'park-raw-'+i),
  'park-bar-': [0,1,2,3].flatMap(i=>Array.from({length:i===0||i===3?6:8},(_,k)=>'park-bar-'+i+'-'+k))
};
for(const id of domReferences) {
  const targets = dynamicIDGroups[id] || [id];
  for(const target of targets) assert.ok(htmlIDs.has(target), 'JavaScript references missing HTML id: '+target);
}

const navigation=main.match(/<nav aria-label="Primary navigation">([\s\S]*?)<\/nav>/);
assert.ok(navigation,'Primary navigation markup exists');
const viewTargets=[...navigation[1].matchAll(/data-view="([^"]+)"/g)].map(match=>match[1]);
assert.equal(new Set(viewTargets).size,viewTargets.length,'Navigation destinations must be unique');
const finderSource=main.match(/const taskDestinations=(\[[\s\S]*?\]);/);
assert.ok(finderSource,'Function finder destinations exist');
const finderDestinations=vm.runInNewContext(finderSource[1],Object.create(null),{timeout:100});
for(const d of finderDestinations){
 if(d.url){assert.ok(/^\/settings(?:#(?:updates|connection|networks))?$/.test(d.url),'Invalid settings destination');continue;}
 assert.ok(viewTargets.includes(d.view),'Finder view is not in primary navigation: '+d.view);
 if(d.tab)assert.ok(htmlIDs.has('research-page-'+d.tab),'Missing research tab: '+d.tab);
 if(d.target)assert.ok(htmlIDs.has(d.target),'Missing finder target: '+d.target);
 if(d.click)assert.ok(htmlIDs.has(d.click),'Missing finder control: '+d.click);
}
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
  getAttribute(name) { return this[name] ?? null; }
  removeAttribute(name) { delete this[name]; }
  querySelector(selector) { return this.children.find(c=>c.tagName===selector)||new FakeElement(selector); }
  querySelectorAll(selector) { return selector==='[data-cal-arc]'?this.children.filter(c=>c.getAttribute&&c.getAttribute('data-cal-arc')!==null):[]; }
  cloneNode() { return new FakeElement(this.tagName,this.id); }
  scrollTo(){}
  checkValidity(){return true;}
  reportValidity(){return true;}
}
const elements=new Map();
const getElement=id=>{
  if(!elements.has(id))elements.set(id,new FakeElement('div',id));
  return elements.get(id);
};
const navButtons=viewTargets.map(view=>{
  const item=new FakeElement('button');item.dataset.view=view;return item;
});
const sections=viewTargets.map(id=>getElement(id));
const document={
  getElementById:getElement,
  createElement:tag=>new FakeElement(tag),
  createElementNS:(_ns,tag)=>new FakeElement(tag),
  createTextNode:text=>({textContent:String(text)}),
  addEventListener(){},
  querySelector:selector=>navButtons.find(b=>selector===`nav [data-view="${b.dataset.view}"]`) || null,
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
    network_type:'physical',capture_interface:'can0',capture_interface_exists:true,
    capture_interface_up:true,capture_interface_state:'up',adapter_connected:true,
    database_frames:2,database_captures:1,database_messages:1,receiver_running:true,
    server_time:'2026-12-11T12:00:00Z',interface_exists:false,interface_state:'Not present'
  },
  '/api/parking':{ready:false},
  '/api/battery/refresh':{running:false,completed:false,retry_after_seconds:0,status:''},
  '/api/research/status':{ready:true,enabled:false,objectives:[],observations:[],script_reviews:[],validation_candidates:[],registered_decoders:[],experiments:[]},
  ...Object.fromEntries([0,1,2,3].map(i=>['/api/parking/calibration?sensor='+i,{samples:[],knots:[],saved_at:''}])),
  '/api/activity-preferences':{default_mode:'control'},
  '/api/activity-sessions':{sessions:[
    {id:1,status:'active',analysis_mode:'grid',interface:'can0',start_frame_id:1,started_at:'2026-12-11T12:00:00Z'},
    {id:2,status:'active',analysis_mode:'grid',interface:'can1',start_frame_id:1,started_at:'2026-12-11T12:00:00Z'}
  ]},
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
  const detailMatch=String(url).match(/^\/api\/activity-sessions\/grid\/message\?session_id=(\d+)&can_id=(\d+)&extended=(\d+)$/);
  if(detailMatch){
    const sessionID=Number(detailMatch[1]),canID=Number(detailMatch[2]);
    if(sessionID===1)await new Promise(resolve=>setTimeout(resolve,30));
    const hex='0x'+canID.toString(16).toUpperCase();
    return {ok:true,json:async()=>({message:{network_id:sessionID,can_id:canID,can_id_hex:hex,extended:false,bytes:[]},field_filters:[]})};
  }
  if(delaySessionOne&&String(url)==='/api/activity-sessions/activity?session_id=1')
    await new Promise(resolve=>setTimeout(resolve,25));
  const gridMatch=String(url).match(/^\/api\/activity-sessions\/grid\?session_id=(\d+)&after_frame_id=(\d+)$/);
  if(gridMatch){
    const sessionID=Number(gridMatch[1]),networkID=sessionID===1?1:2,canID=sessionID===1?291:292;
    return {ok:true,json:async()=>({session_id:sessionID,next_frame_id:2,processed_frames:1,latest_frame_age_ms:10,messages:[{network_id:networkID,can_id:canID,can_id_hex:'0x'+canID.toString(16).toUpperCase(),extended:false,frames:1,first_seen:'2026-12-11T12:00:00Z',last_seen:'2026-12-11T12:00:01Z',last_frame_id:2}]})};
  }
  const data=apiData[String(url)];
  if(!data)throw new Error('Unexpected test API request: '+url);
  return {ok:true,json:async()=>data};
};
const scriptMatch=main.match(/<script>\s*([\s\S]*?)\s*<\/script>/);
assert.ok(scriptMatch,'Could not extract the page JavaScript');
const context={document,fetch:fakeFetch,setInterval(){return 1;},clearInterval(){},setTimeout,clearTimeout,AbortController,performance:{now:()=>Date.now()},console,Date};
vm.runInNewContext(scriptMatch[1],context,{timeout:2000});
const wait=()=>new Promise(resolve=>setTimeout(resolve,0));
(async()=>{
  await wait(); await wait(); await new Promise(resolve=>setTimeout(resolve,25));
  assert.equal(getElement('manual-session-end').disabled,false,'end control should be enabled when either network session is active');
  assert.equal(getElement('manual-session-start').disabled,true,'monitoring must not start duplicate active sessions');
  assert.ok(getElement('manual-grid-can0').children.length>0,'HS-CAN grid should render its own live CAN IDs: '+getElement('manual-grid-status-can0').textContent);
  assert.ok(getElement('manual-grid-can1').children.length>0,'MS-CAN grid should render its own live CAN IDs: '+getElement('manual-grid-status-can1').textContent);
  assert.ok(getElement('manual-grid-status-can0').textContent.includes('CAN IDs'),'HS-CAN grid should report its own activity');
  assert.ok(getElement('manual-grid-status-can1').textContent.includes('CAN IDs'),'MS-CAN grid should report its own activity');
  assert.ok(getElement('manual-vcan-panel').hidden,'virtual CAN panel should remain hidden in VAN mode');
  assert.ok(!htmlIDs.has('manual-network-select'),'simultaneous monitoring must not use an exclusive network selector');
  const hsRequest=context.showManualGridMessage({can_id:291,can_id_hex:'0x123',extended:false},'can0');
  const msRequest=context.showManualGridMessage({can_id:292,can_id_hex:'0x124',extended:false},'can1');
  await Promise.all([hsRequest,msRequest]);
  assert.equal(getElement('manual-grid-detail-body').children[0].textContent,'0x124',
    'late HS-CAN inspector response must not overwrite the newer MS-CAN selection');
  console.log('Manual activity browser runtime checks passed.');
  console.log('Manual activity UI/API and raw-data safety contract checks passed.');
})().catch(error=>{console.error(error);process.exitCode=1;});
