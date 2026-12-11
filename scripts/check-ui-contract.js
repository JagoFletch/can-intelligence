const fs = require('node:fs');
const assert = require('node:assert/strict');

const main = fs.readFileSync('main.go', 'utf8');
const sessions = fs.readFileSync('activity_sessions.go', 'utf8');
const capture = fs.readFileSync('capture.go', 'utf8');
const exporter = fs.readFileSync('scripts/export-dataset.sh', 'utf8');

function requireText(source, text, description) {
  assert.ok(source.includes(text), `Missing UI/API contract: ${description}`);
}

requireText(main, 'let manualActivityRequestID = 0;', 'activity request generation counter');
requireText(main, 'requestID!==manualActivityRequestID||sessionID!==manualSelectedSessionID', 'stale activity response guard');
requireText(main, "if(!sessionID){", 'empty session selection handling');
requireText(main, "setText('manual-session-summary','Choose a session to inspect raw CAN activity.')", 'empty session summary reset');
requireText(main, "save.disabled=!canAnnotate", 'message/field discovery disabled during active session');
requireText(main, 'markByte.disabled=!canAnnotate||activeNoise.has(byteKey)', 'byte exclusion disabled during active session');
requireText(main, 'markBit.disabled=!canAnnotate||activeNoise.has(bitKey)', 'bit exclusion disabled during active session');
requireText(main, "manualSelectedSessionID===manualActiveSessionID", 'end button tied to selected active session');
requireText(main, 'body:JSON.stringify({session_id:sessionID})', 'end request includes exact session ID');
requireText(main, "s.capture_interface_exists", 'dashboard uses selected capture interface');
requireText(main, "s.capture_interface_state", 'dashboard reports selected capture interface state');
requireText(main, "Session #'+createdSessionID+' started, but the session list could not be refreshed", 'start success separated from follow-up refresh failure');

requireText(sessions, 'SessionID int64 `json:"session_id"`', 'end endpoint request contract');
requireText(sessions, 'WHERE id = ? AND status = \'active\'', 'end endpoint only closes requested active session');
requireText(sessions, 'no session was ended', 'mismatched session is rejected without side effects');

requireText(capture, 'catalogueUpdatesDisabled', 'derived catalogue failures do not stop raw capture');
requireText(capture, 'raw frames were retained', 'raw-frame retention warning on catalogue failure');
requireText(exporter, 'SOURCE_DB=', 'exporter reads the configured live database');
requireText(exporter, '.backup', 'exporter creates a consistent SQLite snapshot');
assert.ok(!exporter.includes('A capture is still running. Stop it before exporting.'), 'export must not require stopping the automatic receiver');

console.log('Manual activity UI/API and raw-data safety contract checks passed.');
