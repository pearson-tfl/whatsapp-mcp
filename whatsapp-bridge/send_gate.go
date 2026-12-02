package main

// Send gate: an opt-in check that a send carries the account owner's
// decision code for that exact message. Off by default.
//
// WHATSAPP_SEND_GATE names a decision_code.py (Agent-Harness-Reconfig
// ops/pm-notify/decision_code.py, whose README section "Decision codes" holds
// the approval rule). That alone gates nothing: the check turns on for a chat
// named in store/send-gate/chats.txt ("*" names every chat), and for any
// request that opts in by asking or by carrying a decision_code. A gated
// /api/send or /api/react sends nothing without a code from /api/send/ask or
// /api/react/ask: the bridge writes the owner a preview of the exact request,
// sends it through `decision_code.py ask -`, and records a sha256 of the
// request (recipient, text, reply target, mentions, and the attachment's
// bytes) under the code. A send carrying the code must hash to the same
// value, so any change needs a new code; then `decision_code.py check` runs
// once, right before the send, and burns the code.
//
// Like the bridge token, this stops an agent's mistakes, not a hostile
// process running as the same user.

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"time"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/types"
)

type sendGate struct {
	script string // decision_code.py
	dir    string // one <CODE>.json per ask, holding the request's sha256
}

// decision_code.py's alphabet: no I, O, 0 or 1.
var decisionCodePattern = regexp.MustCompile(`^[A-HJ-NP-Z2-9]{4}$`)

func loadSendGate() *sendGate {
	script := strings.TrimSpace(os.Getenv("WHATSAPP_SEND_GATE"))
	if script == "" {
		return nil
	}
	return &sendGate{script: script, dir: filepath.Join("store", "send-gate")}
}

type gateRecord struct {
	Code   string `json:"code"`
	SHA256 string `json:"sha256"`
	Kind   string `json:"kind"`
	Asked  string `json:"asked"`
}

// digest hashes the request as sent (decision_code cleared by the caller)
// and the bytes of its attachment, if any.
func gateDigest(kind string, req any, mediaPath string) (string, error) {
	h := sha256.New()
	b, err := json.Marshal(struct {
		Kind string `json:"kind"`
		Req  any    `json:"req"`
	}{kind, req})
	if err != nil {
		return "", err
	}
	h.Write(b)
	if mediaPath != "" {
		f, err := os.Open(mediaPath)
		if err != nil {
			return "", fmt.Errorf("cannot read the attachment: %w", err)
		}
		defer func() { _ = f.Close() }()
		if _, err := io.Copy(h, f); err != nil {
			return "", fmt.Errorf("cannot read the attachment: %w", err)
		}
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

// applies reports whether the gate checks this request: an ask, a request
// that carries a code, or a send to a chat named in chats.txt. Whenever it
// cannot tell (an unreadable chats.txt, a failed phone/LID lookup), it gates.
func (g *sendGate) applies(r *http.Request, code, recipient string, client *whatsmeow.Client) bool {
	if strings.HasSuffix(r.URL.Path, "/ask") || strings.TrimSpace(code) != "" {
		return true
	}
	raw, err := os.ReadFile(filepath.Join(g.dir, "chats.txt"))
	if errors.Is(err, os.ErrNotExist) {
		return false
	}
	if err != nil {
		return true
	}
	var named []string
	for _, line := range strings.Split(string(raw), "\n") {
		line = strings.TrimSpace(line)
		if line == "*" {
			return true
		}
		if line != "" && !strings.HasPrefix(line, "#") {
			named = append(named, line)
		}
	}
	if len(named) == 0 {
		return false
	}
	gated, unsure := namedChat(client, recipient, named, false)
	if unsure {
		// A person named in one form and addressed in the other, with no
		// local mapping: ask WhatsApp, as the send itself would
		// (resolveRecipientJID).
		gated, unsure = namedChat(client, recipient, named, true)
	}
	return gated || unsure
}

// namedChat matches recipient against the named chats. unsure means a phone
// number and a LID met with no known mapping between them; applies gates
// when it stays unsure after asking WhatsApp.
func namedChat(client *whatsmeow.Client, recipient string, named []string, online bool) (gated, unsure bool) {
	to, err := chatIdentity(client, recipient, online)
	if err != nil {
		return true, false
	}
	for _, chat := range named {
		id, err := chatIdentity(client, chat, online)
		if err != nil {
			return true, false
		}
		for _, f := range id.forms {
			if slices.Contains(to.forms, f) {
				return true, false
			}
		}
		if to.lone != "" && id.lone != "" && to.lone != id.lone {
			unsure = true
		}
	}
	return false, unsure
}

// identity is a chat in every form the bridge knows; lone is the server of a
// person's JID whose other form (phone number or LID) is unknown.
type identity struct {
	forms []string
	lone  string
}

// chatIdentity reads a chats.txt line or a recipient. online also asks
// WhatsApp for a phone number's LID when the local store has none.
func chatIdentity(client *whatsmeow.Client, chat string, online bool) (identity, error) {
	if !strings.Contains(chat, "@") {
		chat = strings.NewReplacer(" ", "", "+", "", "-", "", "(", "", ")", "").Replace(chat) + "@" + types.DefaultUserServer
	}
	jid, err := types.ParseJID(chat)
	if err != nil {
		return identity{forms: []string{chat}}, nil
	}
	jid = jid.ToNonAD()
	id := identity{forms: []string{jid.String()}}
	ctx := context.Background()
	var alt types.JID
	switch jid.Server {
	case types.DefaultUserServer:
		alt, err = client.Store.LIDs.GetLIDForPN(ctx, jid)
		if err == nil && alt.IsEmpty() && online {
			alt, err = askWhatsAppForLID(client, jid)
		}
	case types.HiddenUserServer:
		alt, err = client.Store.LIDs.GetPNForLID(ctx, jid)
	default:
		return id, nil
	}
	if err != nil {
		return id, err
	}
	if alt.IsEmpty() {
		id.lone = jid.Server
	} else {
		id.forms = append(id.forms, alt.ToNonAD().String())
	}
	return id, nil
}

// askWhatsAppForLID asks WhatsApp for a phone number's LID, as
// resolveRecipientJID does; tests replace it.
var askWhatsAppForLID = askWhatsApp

func askWhatsApp(client *whatsmeow.Client, jid types.JID) (types.JID, error) {
	if !client.IsConnected() {
		return types.EmptyJID, whatsmeow.ErrNotConnected
	}
	info, err := client.GetUserInfo(context.Background(), []types.JID{jid})
	return info[jid].LID, err
}

// run calls decision_code.py and returns its exit code and first stdout line.
func (g *sendGate) run(stdin string, args ...string) (int, string, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	cmd := exec.CommandContext(ctx, "python3", append([]string{g.script}, args...)...)
	cmd.Stdin = strings.NewReader(stdin)
	var out, errOut bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &errOut
	err := cmd.Run()
	line := strings.TrimSpace(strings.SplitN(strings.TrimSpace(out.String()), "\n", 2)[0])
	var exitErr *exec.ExitError
	if errors.As(err, &exitErr) {
		return exitErr.ExitCode(), line, nil
	}
	if err != nil {
		return -1, "", fmt.Errorf("cannot run %s: %v %s", g.script, err, strings.TrimSpace(errOut.String()))
	}
	return 0, line, nil
}

// ask sends the owner the preview with a fresh code and records the
// request's digest under it.
func (g *sendGate) ask(kind, digest, preview string) (string, error) {
	rc, code, err := g.run(preview, "ask", "-")
	if err != nil {
		return "", err
	}
	if rc != 0 || !decisionCodePattern.MatchString(code) {
		return "", fmt.Errorf("decision_code.py ask failed (exit %d): %s", rc, code)
	}
	if err := os.MkdirAll(filepath.Join(g.dir, "used"), 0o700); err != nil {
		return "", err
	}
	rec, _ := json.Marshal(gateRecord{code, digest, kind, time.Now().UTC().Format(time.RFC3339)})
	if err := os.WriteFile(filepath.Join(g.dir, code+".json"), rec, 0o600); err != nil {
		return "", fmt.Errorf("asked John under %s but cannot record it: %w", code, err)
	}
	return code, nil
}

// gateReply answers a gated request: an error status with its reason, or
// 200 with the code a successful ask drew.
type gateReply func(status int, code, message string)

// pass runs the gate for one /api/send, /api/react or /ask request. It
// returns ok when the caller may prepare the send, with the attachment path
// to send (a snapshot of the bytes that were hashed), a cleanup to run after
// the send, and burn, which the caller must call last, right before the
// WhatsApp send, and send only when it returns nil. Otherwise pass has
// already answered through reply.
func (g *sendGate) pass(r *http.Request, kind, code string, req any, mediaPath string, preview func() string, connected bool, reply gateReply) (sendPath string, burn func() error, cleanup func(), ok bool) {
	endpoint := strings.TrimSuffix(r.URL.Path, "/ask")
	if endpoint != r.URL.Path {
		digest, err := gateDigest(kind, req, mediaPath)
		if err == nil {
			code, err = g.ask(kind, digest, preview())
		}
		if err != nil {
			reply(http.StatusForbidden, "", err.Error())
			return "", nil, nil, false
		}
		reply(http.StatusOK, code, fmt.Sprintf("Sent John this exact request with code %s. Once decision_code.py peek %s exits 0, resend the same body to %s with \"decision_code\":\"%s\".", code, code, endpoint, code))
		return "", nil, nil, false
	}
	code = strings.ToUpper(strings.TrimSpace(code))
	sendPath, cleanup, err := g.prepare(endpoint, kind, code, req, mediaPath)
	if err == nil && !connected {
		cleanup()
		err = fmt.Errorf("not connected to WhatsApp; code %s is not used, resend once the bridge is connected", code)
	}
	if err != nil {
		reply(http.StatusForbidden, "", err.Error())
		return "", nil, nil, false
	}
	return sendPath, func() error { return g.burn(endpoint, code) }, cleanup, true
}

// prepare checks, without burning anything, that code was asked on this
// bridge for exactly this request. The attachment is copied first and the
// copy is hashed and sent, so its bytes cannot change after the check.
func (g *sendGate) prepare(endpoint, kind, code string, req any, mediaPath string) (string, func(), error) {
	noop := func() {}
	if code == "" {
		return "", noop, fmt.Errorf("this bridge sends only with John's decision code for this exact message: POST the same body to %s/ask, which sends him the draft with a code, wait for his yes (decision_code.py peek <code>), then resend the same body with \"decision_code\"", endpoint)
	}
	if !decisionCodePattern.MatchString(code) {
		return "", noop, fmt.Errorf("%q is not a decision code; get one from %s/ask", code, endpoint)
	}
	raw, err := os.ReadFile(filepath.Join(g.dir, code+".json"))
	if errors.Is(err, os.ErrNotExist) {
		if _, usedErr := os.Stat(filepath.Join(g.dir, "used", code+".json")); usedErr == nil {
			return "", noop, fmt.Errorf("refused %s: already used; get a new code from %s/ask", code, endpoint)
		}
		return "", noop, fmt.Errorf("no draft was asked under %s on this bridge; get a code for this message from %s/ask", code, endpoint)
	}
	var rec gateRecord
	if err == nil {
		err = json.Unmarshal(raw, &rec)
	}
	if err != nil {
		return "", noop, fmt.Errorf("the record for %s cannot be read: %v", code, err)
	}
	sendPath, cleanup := mediaPath, noop
	if mediaPath != "" {
		dir, err := os.MkdirTemp(g.dir, "sending-")
		if err != nil {
			return "", noop, err
		}
		cleanup = func() { _ = os.RemoveAll(dir) }
		sendPath = filepath.Join(dir, filepath.Base(mediaPath))
		if err := copyFile(mediaPath, sendPath); err != nil {
			cleanup()
			return "", noop, fmt.Errorf("cannot read the attachment: %w", err)
		}
	}
	digest, err := gateDigest(kind, req, sendPath)
	if err == nil && rec.SHA256 != digest {
		err = fmt.Errorf("this message differs from the draft John was asked about under %s (recipient, text, reply, mentions or attachment changed); get a new code from %s/ask", code, endpoint)
	}
	if err != nil {
		cleanup()
		return "", noop, err
	}
	return sendPath, cleanup, nil
}

// burn runs decision_code.py check, which accepts and burns the code only
// when John approved it.
func (g *sendGate) burn(endpoint, code string) error {
	rc, line, err := g.run("", "check", code)
	if err != nil {
		return err
	}
	switch rc {
	case 0:
		// Archived, not deleted; decision_code.py has burned the code itself.
		_ = os.Rename(filepath.Join(g.dir, code+".json"), filepath.Join(g.dir, "used", code+".json"))
		return nil
	case 1:
		return fmt.Errorf("%s; John has not approved yet: wait (decision_code.py peek %s) and resend", line, code)
	case 3:
		return fmt.Errorf("%s; do not send this draft", line)
	default:
		return fmt.Errorf("%s; get a new code from %s/ask", line, endpoint)
	}
}

func copyFile(src, dst string) error {
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer func() { _ = in.Close() }()
	out, err := os.OpenFile(dst, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return err
	}
	if _, err := io.Copy(out, in); err != nil {
		_ = out.Close()
		return err
	}
	return out.Close()
}

// sendPreview is the text the owner approves, built from the request itself.
func sendPreview(port int, chatName string, req SendMessageRequest, mediaPath string) string {
	var b strings.Builder
	fmt.Fprintf(&b, "An agent asks to send this from your number on WhatsApp bridge port %d.\n", port)
	fmt.Fprintf(&b, "To: %s", req.Recipient)
	if chatName != "" {
		fmt.Fprintf(&b, " (%s)", chatName)
	}
	b.WriteString("\n")
	if req.QuotedMessageID != "" {
		fmt.Fprintf(&b, "In reply to message %s: %q\n", req.QuotedMessageID, req.QuotedContent)
	}
	if len(req.Mentions) > 0 {
		fmt.Fprintf(&b, "Mentions: %s\n", strings.Join(req.Mentions, ", "))
	}
	if mediaPath != "" {
		size := int64(-1)
		if fi, err := os.Stat(mediaPath); err == nil {
			size = fi.Size()
		}
		fmt.Fprintf(&b, "Attachment (not shown here): %s, %d bytes\n", filepath.Base(mediaPath), size)
	}
	fmt.Fprintf(&b, "\nMessage:\n%s", req.Message)
	return b.String()
}

func reactPreview(port int, chatName string, req ReactRequest) string {
	to := req.Recipient
	if chatName != "" {
		to += " (" + chatName + ")"
	}
	what := fmt.Sprintf("the reaction %s", *req.Emoji)
	if *req.Emoji == "" {
		what = "removal of your reaction"
	}
	return fmt.Sprintf("An agent asks to send %s from your number on WhatsApp bridge port %d.\nTo: %s\nOn message: %s",
		what, port, to, req.MessageID)
}
