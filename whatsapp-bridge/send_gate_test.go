package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/types"
)

const gateToken = "supersecrettoken1234567890abcdef"

// stubDecisionCode stands in for Agent-Harness-Reconfig's
// ops/pm-notify/decision_code.py: `ask -` saves stdin and prints the code
// in $STUB_DIR/code; `check CODE` exits with $STUB_DIR/check-CODE (1,
// still waiting, when absent) and, on 0, burns the code so the next check
// exits 2.
const stubDecisionCode = `import os, pathlib, sys
d = pathlib.Path(os.environ["STUB_DIR"])
cmd = sys.argv[1]
if cmd == "ask":
    (d / "asked.txt").write_text(sys.stdin.read())
    print((d / "code").read_text().strip())
    sys.exit(0)
code = sys.argv[2]
with open(d / "calls.txt", "a") as f:
    f.write("%s %s\n" % (cmd, code))
if (d / ("used-" + code)).exists():
    print("refused %s: already used" % code); sys.exit(2)
f = d / ("check-" + code)
rc = int(f.read_text()) if f.exists() else 1
print({0: "accepted", 1: "waiting", 2: "refused", 3: "declined"}[rc] + " " + code)
if rc == 0 and cmd == "check":
    (d / ("used-" + code)).touch()
sys.exit(rc)
`

// gateEnv turns the gate on with the stub, in a scratch working directory
// (the gate keeps its records under store/), and returns the stub's folder.
func gateEnv(t *testing.T, code string) string {
	t.Helper()
	t.Chdir(t.TempDir())
	dir := t.TempDir()
	script := filepath.Join(dir, "decision_code.py")
	if err := os.WriteFile(script, []byte(stubDecisionCode), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "code"), []byte(code), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("WHATSAPP_SEND_GATE", script)
	t.Setenv("STUB_DIR", dir)
	return dir
}

func gatePost(t *testing.T, h http.Handler, path, body string) (int, string) {
	t.Helper()
	req := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:8080"+path, strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer "+gateToken)
	req.Header.Set("Content-Type", "application/json")
	resp := httptest.NewRecorder()
	h.ServeHTTP(resp, req)
	return resp.Code, resp.Body.String()
}

func gateMux(t *testing.T, roots []string) http.Handler {
	return newRESTMux(newTestClient(&mockLIDStore{}), newTestMessageStore(t), 8080, gateToken, roots)
}

const draft = `{"recipient":"15551234567@s.whatsapp.net","message":"See you at 3"}`

func withCode(body, code string) string {
	return strings.TrimSuffix(body, "}") + `,"decision_code":"` + code + `"}`
}

// gateChats writes the setting naming the chats whose sends need a code.
func gateChats(t *testing.T, lines ...string) {
	t.Helper()
	dir := filepath.Join("store", "send-gate")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "chats.txt"), []byte(strings.Join(lines, "\n")), 0o600); err != nil {
		t.Fatal(err)
	}
}

func TestSendGate_SendWithoutCodeIsRefused(t *testing.T) {
	gateEnv(t, "RVAW")
	gateChats(t, "15551234567")
	status, body := gatePost(t, gateMux(t, nil), "/api/send", draft)
	if status != http.StatusForbidden {
		t.Fatalf("status = %d, want 403; body %s", status, body)
	}
	if !strings.Contains(body, "decision code") || !strings.Contains(body, "/api/send/ask") {
		t.Fatalf("refusal does not tell the agent how to get a code: %s", body)
	}
}

func TestSendGate_OffWhenUnconfigured(t *testing.T) {
	t.Setenv("WHATSAPP_SEND_GATE", "")
	status, body := gatePost(t, gateMux(t, nil), "/api/send", draft)
	if status == http.StatusForbidden {
		t.Fatalf("an ungated bridge refused a send: %s", body)
	}
}

const react = `{"recipient":"15551234567@s.whatsapp.net","message_id":"3AABCDEF01234567","emoji":"👍"}`

// refused reports whether the gate stopped the request for want of a code.
func refused(t *testing.T, h http.Handler, path, body string) bool {
	t.Helper()
	status, reply := gatePost(t, h, path, body)
	if status == http.StatusForbidden && !strings.Contains(reply, "decision code") {
		t.Fatalf("%s refused for another reason: %s", path, reply)
	}
	return status == http.StatusForbidden
}

// With the gate installed but no chat named, the bridge sends as before:
// no code, no call to decision_code.py.
func TestSendGate_DefaultRouteSendsWithoutACode(t *testing.T) {
	dir := gateEnv(t, "RVAW")
	h := gateMux(t, nil)
	if refused(t, h, "/api/send", draft) || refused(t, h, "/api/react", react) {
		t.Fatal("the default route refused an uncoded request")
	}
	if _, err := os.Stat(filepath.Join(dir, "calls.txt")); err == nil {
		t.Fatal("the default route ran decision_code.py")
	}
}

// John turns the check on per chat in store/send-gate/chats.txt, or for
// every chat with "*", and off again by removing the line.
func TestSendGate_ChatSettingTurnsTheCheckOnAndOff(t *testing.T) {
	gateEnv(t, "RVAW")
	h := gateMux(t, nil)
	other := strings.Replace(draft, "15551234567", "15559876543", 1)

	gateChats(t, "# clients John named", "+1 555 123 4567")
	if !refused(t, h, "/api/send", draft) || !refused(t, h, "/api/react", react) {
		t.Fatal("a named chat took an uncoded request")
	}
	if refused(t, h, "/api/send", other) {
		t.Fatal("a chat John did not name needed a code")
	}

	gateChats(t, "*")
	if !refused(t, h, "/api/send", other) {
		t.Fatal(`"*" did not turn the check on for every chat`)
	}

	gateChats(t, "# 15551234567 off again")
	if refused(t, h, "/api/send", draft) || refused(t, h, "/api/react", react) {
		t.Fatal("removing the chat did not turn the check off")
	}
}

// A chat named by phone number is also gated when addressed by its LID,
// and the other way round.
func TestSendGate_ChatSettingCoversBothJIDForms(t *testing.T) {
	gateEnv(t, "RVAW")
	pn := types.JID{User: "15551234567", Server: types.DefaultUserServer}
	lid := types.JID{User: "99887766554433", Server: types.HiddenUserServer}
	lids := &mockLIDStore{lidByPN: map[types.JID]types.JID{pn: lid}, pnByLID: map[types.JID]types.JID{lid: pn}}
	h := newRESTMux(newTestClient(lids), newTestMessageStore(t), 8080, gateToken, nil)

	gateChats(t, "15551234567")
	if !refused(t, h, "/api/send", strings.Replace(draft, "15551234567@s.whatsapp.net", "99887766554433@lid", 1)) {
		t.Fatal("the LID form of a named phone number was not gated")
	}
	gateChats(t, "99887766554433@lid")
	if !refused(t, h, "/api/send", draft) {
		t.Fatal("the phone form of a named LID was not gated")
	}
}

// failingLIDStore cannot answer a phone/LID lookup.
type failingLIDStore struct{ mockLIDStore }

func (failingLIDStore) GetLIDForPN(context.Context, types.JID) (types.JID, error) {
	return types.EmptyJID, errors.New("lid store down")
}

func (failingLIDStore) GetPNForLID(context.Context, types.JID) (types.JID, error) {
	return types.EmptyJID, errors.New("lid store down")
}

// When the bridge cannot tell whether a recipient is a named chat in its
// other form (no local phone/LID mapping, and WhatsApp cannot be asked, or a
// lookup fails), it gates rather than sends unchecked.
func TestSendGate_UnknownJIDFormIsGated(t *testing.T) {
	gateEnv(t, "RVAW")
	h := gateMux(t, nil)
	byLID := strings.Replace(draft, "15551234567@s.whatsapp.net", "99887766554433@lid", 1)

	gateChats(t, "99887766554433@lid")
	if !refused(t, h, "/api/send", draft) {
		t.Fatal("a phone number with no known LID went out unchecked to a chat named by LID")
	}
	gateChats(t, "15551234567")
	if !refused(t, h, "/api/send", byLID) {
		t.Fatal("a LID with no known phone number went out unchecked to a chat named by phone")
	}

	failing := newRESTMux(newTestClient(&failingLIDStore{}), newTestMessageStore(t), 8080, gateToken, nil)
	gateChats(t, "15559876543")
	if !refused(t, failing, "/api/send", draft) {
		t.Fatal("a failed LID lookup let a send through unchecked")
	}
}

// When WhatsApp is asked, its answer decides: the named LID gates, another
// person's LID does not, and no LID at all still leaves the bridge unsure,
// so it gates.
func TestSendGate_WhatsAppAnswerDecidesAnUnmappedNumber(t *testing.T) {
	gateEnv(t, "RVAW")
	h := gateMux(t, nil)
	gateChats(t, "99887766554433@lid")
	for _, c := range []struct {
		answer string
		gated  bool
	}{{"99887766554433", true}, {"11112222333344", false}, {"", true}} {
		askWhatsAppForLID = func(*whatsmeow.Client, types.JID) (types.JID, error) {
			if c.answer == "" {
				return types.EmptyJID, nil
			}
			return types.JID{User: c.answer, Server: types.HiddenUserServer}, nil
		}
		if got := refused(t, h, "/api/send", draft); got != c.gated {
			t.Errorf("WhatsApp answers LID %q: gated %v, want %v", c.answer, got, c.gated)
		}
	}
	askWhatsAppForLID = askWhatsApp
}

// A caller that opts in by carrying a code is held to it, named chat or not.
func TestSendGate_CodeOnAnUnnamedChatIsStillChecked(t *testing.T) {
	gateEnv(t, "RVAW")
	status, body := gatePost(t, gateMux(t, nil), "/api/send", withCode(draft, "RVAW"))
	if status != http.StatusForbidden || !strings.Contains(body, "no draft was asked") {
		t.Fatalf("unasked code: status %d body %s", status, body)
	}
}

// sendNow runs the gate for an /api/send body on a connected bridge (the
// test client never is), burning last as the handler does, and returns
// whether the send would go ahead, the refusal, and the path it sends.
func sendNow(t *testing.T, body string) (bool, string, string) {
	t.Helper()
	var req SendMessageRequest
	if err := json.Unmarshal([]byte(body), &req); err != nil {
		t.Fatal(err)
	}
	code := req.DecisionCode
	req.DecisionCode = ""
	return passNow(t, "/api/send", "send", code, req, req.MediaPath)
}

func reactNow(t *testing.T, body string) (bool, string) {
	t.Helper()
	var req ReactRequest
	if err := json.Unmarshal([]byte(body), &req); err != nil {
		t.Fatal(err)
	}
	code := req.DecisionCode
	req.DecisionCode = ""
	ok, said, _ := passNow(t, "/api/react", "react", code, req, "")
	return ok, said
}

func passNow(t *testing.T, path, kind, code string, req any, media string) (bool, string, string) {
	t.Helper()
	r := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:8080"+path, nil)
	var said string
	sendPath, burn, cleanup, ok := loadSendGate().pass(r, kind, code, req, media,
		func() string { return "" }, true, func(_ int, _, message string) { said = message })
	if !ok {
		return false, said, ""
	}
	t.Cleanup(cleanup)
	if err := burn(); err != nil {
		return false, err.Error(), ""
	}
	return true, "", sendPath
}

func TestSendGate_ApprovedCodeSends(t *testing.T) {
	dir := gateEnv(t, "RVAW")
	h := gateMux(t, nil)
	status, body := gatePost(t, h, "/api/send/ask", draft)
	if status != http.StatusOK {
		t.Fatalf("ask status = %d; body %s", status, body)
	}
	var asked struct {
		Success bool   `json:"success"`
		Code    string `json:"code"`
	}
	if err := json.Unmarshal([]byte(body), &asked); err != nil || !asked.Success || asked.Code != "RVAW" {
		t.Fatalf("ask reply = %s", body)
	}
	preview, _ := os.ReadFile(filepath.Join(dir, "asked.txt"))
	for _, want := range []string{"15551234567@s.whatsapp.net", "See you at 3", "8080"} {
		if !strings.Contains(string(preview), want) {
			t.Errorf("John's preview lacks %q:\n%s", want, preview)
		}
	}
	_ = os.WriteFile(filepath.Join(dir, "check-RVAW"), []byte("0"), 0o600)

	// A disconnected bridge refuses before check, so the code stays usable.
	status, body = gatePost(t, h, "/api/send", withCode(draft, "RVAW"))
	if status != http.StatusForbidden || !strings.Contains(body, "not used") {
		t.Fatalf("disconnected send: status %d body %s", status, body)
	}
	if calls, _ := os.ReadFile(filepath.Join(dir, "calls.txt")); len(calls) != 0 {
		t.Fatalf("a disconnected send ran decision_code: %q", calls)
	}

	if ok, said, _ := sendNow(t, withCode(draft, "rvaw")); !ok {
		t.Fatalf("approved send refused: %s", said)
	}
	calls, _ := os.ReadFile(filepath.Join(dir, "calls.txt"))
	if string(calls) != "check RVAW\n" {
		t.Fatalf("decision_code calls = %q, want one check", calls)
	}
	// The code is burned: the same send again is refused.
	status, body = gatePost(t, h, "/api/send", withCode(draft, "RVAW"))
	if status != http.StatusForbidden || !strings.Contains(body, "already used") {
		t.Fatalf("reused code: status %d body %s", status, body)
	}
}

func TestSendGate_RefusesUnapprovedAndUnknownCodes(t *testing.T) {
	dir := gateEnv(t, "RVAW")
	if status, body := gatePost(t, gateMux(t, nil), "/api/send/ask", draft); status != http.StatusOK {
		t.Fatalf("ask: %d %s", status, body)
	}
	cases := []struct {
		name, code, check, want string
	}{
		{"waiting for John", "RVAW", "", "waiting"},
		{"declined", "RVAW", "3", "declined"},
		{"expired or dead", "RVAW", "2", "refused"},
		{"never asked on this bridge", "KXQP", "0", "no draft"},
		{"not a code", "--help", "0", "not a decision code"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := filepath.Join(dir, "check-"+tc.code)
			if tc.check != "" {
				_ = os.WriteFile(f, []byte(tc.check), 0o600)
				defer func() { _ = os.Remove(f) }()
			}
			ok, said, _ := sendNow(t, withCode(draft, tc.code))
			if ok || !strings.Contains(said, tc.want) {
				t.Fatalf("ok %v said %q, want a refusal containing %q", ok, said, tc.want)
			}
		})
	}
}

func TestSendGate_ChangedBytesNeedANewCode(t *testing.T) {
	dir := gateEnv(t, "RVAW")
	root, _ := filepath.EvalSymlinks(t.TempDir())
	pic := filepath.Join(root, "pic.jpg")
	_ = os.WriteFile(pic, []byte("first"), 0o600)
	h := gateMux(t, []string{root})
	withPic := `{"recipient":"15551234567@s.whatsapp.net","message":"See you at 3","media_path":"` + pic + `"}`
	if status, body := gatePost(t, h, "/api/send/ask", withPic); status != http.StatusOK {
		t.Fatalf("ask: %d %s", status, body)
	}
	preview, _ := os.ReadFile(filepath.Join(dir, "asked.txt"))
	if !strings.Contains(string(preview), "pic.jpg") {
		t.Errorf("preview does not name the attachment:\n%s", preview)
	}
	_ = os.WriteFile(filepath.Join(dir, "check-RVAW"), []byte("0"), 0o600)

	changed := map[string]string{
		"text":      strings.Replace(withPic, "at 3", "at 4", 1),
		"recipient": strings.Replace(withPic, "15551234567", "15559999999", 1),
		"reply-to":  strings.TrimSuffix(withPic, "}") + `,"quoted_message_id":"3AAB"}`,
	}
	for name, body := range changed {
		status, reply := gatePost(t, h, "/api/send", withCode(body, "RVAW"))
		if status != http.StatusForbidden || !strings.Contains(reply, "differs") {
			t.Errorf("%s changed: status %d body %s", name, status, reply)
		}
	}
	_ = os.WriteFile(pic, []byte("second"), 0o600)
	status, reply := gatePost(t, h, "/api/send", withCode(withPic, "RVAW"))
	if status != http.StatusForbidden || !strings.Contains(reply, "differs") {
		t.Errorf("attachment changed: status %d body %s", status, reply)
	}
	// None of those refusals reached check, so the code is still unburned.
	if calls, _ := os.ReadFile(filepath.Join(dir, "calls.txt")); len(calls) != 0 {
		t.Errorf("a changed send ran decision_code: %q", calls)
	}

	// Back to the approved bytes, the send goes ahead from a copy, so a
	// rewrite of the source after the check does not change what is sent.
	_ = os.WriteFile(pic, []byte("first"), 0o600)
	ok, said, sent := sendNow(t, withCode(withPic, "RVAW"))
	if !ok {
		t.Fatalf("approved attachment refused: %s", said)
	}
	_ = os.WriteFile(pic, []byte("swapped"), 0o600)
	if got, _ := os.ReadFile(sent); string(got) != "first" || sent == pic || filepath.Base(sent) != "pic.jpg" {
		t.Errorf("sends %s holding %q, want a pic.jpg copy holding the approved bytes", sent, got)
	}
}

func TestSendGate_ReactionNeedsACode(t *testing.T) {
	dir := gateEnv(t, "RVAW")
	h := gateMux(t, nil)
	gateChats(t, "15551234567")
	if status, body := gatePost(t, h, "/api/react", react); status != http.StatusForbidden || !strings.Contains(body, "/api/react/ask") {
		t.Fatalf("uncoded reaction: status %d body %s", status, body)
	}
	if status, body := gatePost(t, h, "/api/react/ask", react); status != http.StatusOK {
		t.Fatalf("react ask: %d %s", status, body)
	}
	preview, _ := os.ReadFile(filepath.Join(dir, "asked.txt"))
	if !strings.Contains(string(preview), "👍") || !strings.Contains(string(preview), "3AABCDEF01234567") {
		t.Errorf("reaction preview:\n%s", preview)
	}
	_ = os.WriteFile(filepath.Join(dir, "check-RVAW"), []byte("0"), 0o600)
	other := strings.Replace(react, "👍", "❤️", 1)
	if status, body := gatePost(t, h, "/api/react", withCode(other, "RVAW")); status != http.StatusForbidden || !strings.Contains(body, "differs") {
		t.Fatalf("changed emoji: status %d body %s", status, body)
	}
	if status, body := gatePost(t, h, "/api/react", withCode(react, "RVAW")); status != http.StatusForbidden || !strings.Contains(body, "not used") {
		t.Fatalf("approved reaction on a disconnected bridge: status %d body %s", status, body)
	}
	if ok, said := reactNow(t, withCode(react, "RVAW")); !ok {
		t.Fatalf("approved reaction refused: %s", said)
	}
	if calls, _ := os.ReadFile(filepath.Join(dir, "calls.txt")); string(calls) != "check RVAW\n" {
		t.Fatalf("decision_code calls = %q, want one check", calls)
	}
}

// TestSendGate_RealDecisionCode runs the gate against a real
// decision_code.py (SEND_GATE_E2E_SCRIPT names it) with a throwaway state
// folder, a throwaway approvals store, and a stub in place of the agent
// bridge, so nothing reaches WhatsApp. Skipped when unset.
func TestSendGate_RealDecisionCode(t *testing.T) {
	script := os.Getenv("SEND_GATE_E2E_SCRIPT")
	if script == "" {
		t.Skip("SEND_GATE_E2E_SCRIPT not set")
	}
	t.Chdir(t.TempDir())
	state := t.TempDir()
	var johnJID, askBody string
	stub := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var p struct{ Recipient, Message string }
		_ = json.NewDecoder(r.Body).Decode(&p)
		johnJID, askBody = p.Recipient, p.Message
		_, _ = w.Write([]byte(`{"success":true,"id":"ASKID1"}`))
	}))
	defer stub.Close()
	db, err := sql.Open("sqlite3", filepath.Join(state, "messages.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	if _, err := db.Exec(`CREATE TABLE messages (chat_jid TEXT, sender TEXT, content TEXT,
		timestamp TEXT, is_from_me BOOLEAN, quoted_message_id TEXT)`); err != nil {
		t.Fatal(err)
	}
	t.Setenv("WHATSAPP_SEND_GATE", script)
	t.Setenv("SIGNAL_WA_STATE_DIR", state)
	t.Setenv("SIGNAL_WA_DB", filepath.Join(state, "messages.db"))
	t.Setenv("SIGNAL_WA_BRIDGE_URL", stub.URL)
	h := gateMux(t, nil)

	status, body := gatePost(t, h, "/api/send/ask", draft)
	var asked struct{ Code string }
	_ = json.Unmarshal([]byte(body), &asked)
	if status != http.StatusOK || asked.Code == "" {
		t.Fatalf("ask: %d %s", status, body)
	}
	if !strings.Contains(askBody, "See you at 3") || !strings.Contains(askBody, "Decision code: "+asked.Code) {
		t.Fatalf("John was asked: %q", askBody)
	}
	if ok, said, _ := sendNow(t, withCode(draft, asked.Code)); ok || !strings.Contains(said, "waiting") {
		t.Fatalf("before John answers: ok %v said %q", ok, said)
	}
	reply := func(content string) {
		_, err := db.Exec(`INSERT INTO messages VALUES (?, ?, ?, ?, 0, '')`, johnJID,
			strings.SplitN(johnJID, "@", 2)[0], content, time.Now().UTC().Add(time.Second).Format(time.RFC3339))
		if err != nil {
			t.Fatal(err)
		}
	}
	reply("no " + asked.Code)
	if ok, said, _ := sendNow(t, withCode(draft, asked.Code)); ok || !strings.Contains(said, "declined") {
		t.Fatalf("John declined: ok %v said %q", ok, said)
	}
	time.Sleep(1100 * time.Millisecond)
	reply("yes " + asked.Code)
	changed := strings.Replace(draft, "at 3", "at 4", 1)
	if status, body := gatePost(t, h, "/api/send", withCode(changed, asked.Code)); status != http.StatusForbidden || !strings.Contains(body, "differs") {
		t.Fatalf("changed text: %d %s", status, body)
	}
	if status, body := gatePost(t, h, "/api/send", withCode(draft, asked.Code)); status != http.StatusForbidden || !strings.Contains(body, "not used") {
		t.Fatalf("approved send on a disconnected bridge: %d %s", status, body)
	}
	if _, err := os.Stat(filepath.Join(state, "decisions", asked.Code+".json")); err != nil {
		t.Fatalf("a disconnected send burned the code: %v", err)
	}
	if ok, said, _ := sendNow(t, withCode(draft, asked.Code)); !ok {
		t.Fatalf("approved send refused: %s", said)
	}
	if _, err := os.Stat(filepath.Join(state, "decisions", "used", asked.Code+".json")); err != nil {
		t.Fatalf("decision_code.py did not burn the code: %v", err)
	}
	if status, body := gatePost(t, h, "/api/send", withCode(draft, asked.Code)); status != http.StatusForbidden || !strings.Contains(body, "already used") {
		t.Fatalf("reused code: %d %s", status, body)
	}

	// A second ask, aged past decision_code.py's 24 hours, is dead.
	status, body = gatePost(t, h, "/api/send/ask", draft)
	_ = json.Unmarshal([]byte(body), &asked)
	rec := filepath.Join(state, "decisions", asked.Code+".json")
	raw, err := os.ReadFile(rec)
	if status != http.StatusOK || err != nil {
		t.Fatalf("second ask: %d %s %v", status, body, err)
	}
	var r map[string]any
	_ = json.Unmarshal(raw, &r)
	r["asked"] = time.Now().UTC().Add(-25 * time.Hour).Format(time.RFC3339)
	raw, _ = json.Marshal(r)
	_ = os.WriteFile(rec, raw, 0o600)
	reply("yes " + asked.Code)
	if ok, said, _ := sendNow(t, withCode(draft, asked.Code)); ok || !strings.Contains(said, "older than") {
		t.Fatalf("expired code: ok %v said %q", ok, said)
	}
}

// A send that fails while it is prepared never reaches the burn, so John's
// code stays usable for a retry.
func TestSendGate_FailedPreparationDoesNotBurn(t *testing.T) {
	burned := false
	ok, _ := sendWhatsAppMessage(newTestClient(&mockLIDStore{}), newTestMessageStore(t),
		"15551234567@s.whatsapp.net", "See you at 3", "", "", "", "", nil,
		func() error { burned = true; return nil })
	if ok || burned {
		t.Fatalf("ok %v burned %v, want a failed send that did not burn", ok, burned)
	}
}
