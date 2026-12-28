package main

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"os"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"go.mau.fi/whatsmeow"
	waProto "go.mau.fi/whatsmeow/binary/proto"
	"go.mau.fi/whatsmeow/proto/waCommon"
	"go.mau.fi/whatsmeow/proto/waHistorySync"
	"go.mau.fi/whatsmeow/proto/waWeb"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	waLog "go.mau.fi/whatsmeow/util/log"
	"google.golang.org/protobuf/proto"
)

type fakePairClient struct {
	mu sync.Mutex

	hasDeviceID bool
	qrChan      chan whatsmeow.QRChannelItem
	getQRErr    error
	connectErr  error

	pairCode string
	pairErr  error

	events []string

	pairCalls       int
	pairPhoneArg    string
	pairPushArg     bool
	pairClientType  whatsmeow.PairClientType
	pairDisplayName string

	onConnect func(f *fakePairClient)
	onPair    func(f *fakePairClient)
}

func (f *fakePairClient) record(evt string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.events = append(f.events, evt)
}

func (f *fakePairClient) HasDeviceID() bool {
	return f.hasDeviceID
}

func (f *fakePairClient) GetQRChannel(_ context.Context) (<-chan whatsmeow.QRChannelItem, error) {
	f.record("get_qr_channel")
	if f.getQRErr != nil {
		return nil, f.getQRErr
	}
	return f.qrChan, nil
}

func (f *fakePairClient) Connect() error {
	f.record("connect")
	if f.connectErr != nil {
		return f.connectErr
	}
	if f.onConnect != nil {
		f.onConnect(f)
	}
	return nil
}

func (f *fakePairClient) PairPhone(_ context.Context, phone string, showPush bool, clientType whatsmeow.PairClientType, displayName string) (string, error) {
	f.mu.Lock()
	f.events = append(f.events, "pair_phone")
	f.pairCalls++
	f.pairPhoneArg = phone
	f.pairPushArg = showPush
	f.pairClientType = clientType
	f.pairDisplayName = displayName
	onPair := f.onPair
	code := f.pairCode
	err := f.pairErr
	f.mu.Unlock()

	if onPair != nil {
		onPair(f)
	}
	return code, err
}

func (f *fakePairClient) WaitPostPair(_ context.Context) {
	f.record("wait_post_pair")
}

func (f *fakePairClient) Disconnect() {
	f.record("disconnect")
}

type recordingWriteCloser struct {
	mu       sync.Mutex
	buf      bytes.Buffer
	closed   bool
	writeErr error
	closeErr error
}

func (w *recordingWriteCloser) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.writeErr != nil {
		return 0, w.writeErr
	}
	return w.buf.Write(p)
}

func (w *recordingWriteCloser) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.closed = true
	return w.closeErr
}

func (w *recordingWriteCloser) len() int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.buf.Len()
}

func (w *recordingWriteCloser) isClosed() bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.closed
}

func TestRunPairPhoneOnceWaitsForFirstQRIgnoresLaterCodesAndPairs(t *testing.T) {
	qrCh := make(chan whatsmeow.QRChannelItem, 8)
	fake := &fakePairClient{
		qrChan:   qrCh,
		pairCode: "ABCD-1234",
		onConnect: func(f *fakePairClient) {
			go func() {
				f.record("emit_qr_1")
				qrCh <- whatsmeow.QRChannelItem{Event: whatsmeow.QRChannelEventCode, Code: "qr-1"}
			}()
		},
		onPair: func(f *fakePairClient) {
			go func() {
				qrCh <- whatsmeow.QRChannelItem{Event: whatsmeow.QRChannelEventCode, Code: "qr-2"}
				qrCh <- whatsmeow.QRChannelItem{Event: whatsmeow.QRChannelEventCode, Code: "qr-3"}
				qrCh <- whatsmeow.QRChannelSuccess
				close(qrCh)
			}()
		},
	}

	sink := &recordingWriteCloser{}
	outcome, err := runPairPhoneOnce(context.Background(), fake, "447700900123", sink, 5*time.Second)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if outcome != pairOutcomePaired {
		t.Fatalf("outcome = %q, want %q", outcome, pairOutcomePaired)
	}
	if fake.pairCalls != 1 {
		t.Fatalf("PairPhone called %d times, want 1", fake.pairCalls)
	}
	if fake.pairPhoneArg != "447700900123" {
		t.Errorf("phone = %q, want %q", fake.pairPhoneArg, "447700900123")
	}
	if !fake.pairPushArg {
		t.Errorf("showPushNotification = false, want true")
	}
	if fake.pairClientType != whatsmeow.PairClientChrome {
		t.Errorf("clientType = %q, want %q", fake.pairClientType, whatsmeow.PairClientChrome)
	}
	if fake.pairDisplayName != "Chrome (Linux)" {
		t.Errorf("displayName = %q, want %q", fake.pairDisplayName, "Chrome (Linux)")
	}
	if sink.buf.String() != "ABCD-1234\n" {
		t.Errorf("sink = %q, want %q", sink.buf.String(), "ABCD-1234\n")
	}
	if !sink.closed {
		t.Errorf("code sink was not closed after writing code")
	}

	wantOrder := "get_qr_channel,connect,emit_qr_1,pair_phone,wait_post_pair,disconnect"
	if got := strings.Join(fake.events, ","); got != wantOrder {
		t.Errorf("event order = %q, want %q", got, wantOrder)
	}
}

func TestRunPairPhoneOnceExpiresWhenWindowClosesWithoutSecondCode(t *testing.T) {
	qrCh := make(chan whatsmeow.QRChannelItem, 10)
	fake := &fakePairClient{
		qrChan:   qrCh,
		pairCode: "WXYZ-5678",
		onConnect: func(f *fakePairClient) {
			go func() {
				for i := 0; i < 6; i++ {
					qrCh <- whatsmeow.QRChannelItem{Event: whatsmeow.QRChannelEventCode, Code: "qr"}
				}
				qrCh <- whatsmeow.QRChannelTimeout
				close(qrCh)
			}()
		},
	}

	sink := &recordingWriteCloser{}
	outcome, err := runPairPhoneOnce(context.Background(), fake, "447700900123", sink, 5*time.Second)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if outcome != pairOutcomeExpired {
		t.Fatalf("outcome = %q, want %q", outcome, pairOutcomeExpired)
	}
	if fake.pairCalls != 1 {
		t.Fatalf("PairPhone called %d times, want 1", fake.pairCalls)
	}
	if sink.buf.String() != "WXYZ-5678\n" {
		t.Errorf("sink = %q, want %q", sink.buf.String(), "WXYZ-5678\n")
	}
}

func TestRunPairPhoneOnceExpiresOnSafetyTimeoutAfterCode(t *testing.T) {
	qrCh := make(chan whatsmeow.QRChannelItem, 2)
	fake := &fakePairClient{
		qrChan:   qrCh,
		pairCode: "SAFE-9999",
		onConnect: func(f *fakePairClient) {
			qrCh <- whatsmeow.QRChannelItem{Event: whatsmeow.QRChannelEventCode, Code: "qr-1"}
		},
	}

	sink := &recordingWriteCloser{}
	outcome, err := runPairPhoneOnce(context.Background(), fake, "447700900123", sink, 30*time.Millisecond)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if outcome != pairOutcomeExpired {
		t.Fatalf("outcome = %q, want %q", outcome, pairOutcomeExpired)
	}
	if fake.pairCalls != 1 {
		t.Fatalf("PairPhone called %d times, want 1", fake.pairCalls)
	}
}

func TestRunPairPhoneOnceRejectsAlreadyPairedStore(t *testing.T) {
	fake := &fakePairClient{hasDeviceID: true}
	sink := &recordingWriteCloser{}
	_, err := runPairPhoneOnce(context.Background(), fake, "447700900123", sink, 5*time.Second)
	if err == nil {
		t.Fatal("expected error for already-paired store, got nil")
	}
	if len(fake.events) != 0 {
		t.Errorf("expected no client calls, got %v", fake.events)
	}
	if sink.buf.Len() != 0 {
		t.Errorf("expected empty sink, got %q", sink.buf.String())
	}
}

func TestRunPairPhoneOnceFailsWithoutCallingPairPhoneOnEarlyTimeout(t *testing.T) {
	qrCh := make(chan whatsmeow.QRChannelItem, 2)
	fake := &fakePairClient{
		qrChan:   qrCh,
		pairCode: "NOPE-0000",
		onConnect: func(f *fakePairClient) {
			qrCh <- whatsmeow.QRChannelTimeout
			close(qrCh)
		},
	}

	sink := &recordingWriteCloser{}
	_, err := runPairPhoneOnce(context.Background(), fake, "447700900123", sink, 5*time.Second)
	if err == nil {
		t.Fatal("expected error when socket times out before first QR event")
	}
	if fake.pairCalls != 0 {
		t.Errorf("PairPhone called %d times, want 0", fake.pairCalls)
	}
	if sink.buf.Len() != 0 {
		t.Errorf("expected empty sink, got %q", sink.buf.String())
	}
}

func TestRunPairPhoneOnceRedactsPhoneAndCodeFromErrors(t *testing.T) {
	const secretPhone = "447700900123"
	const secretCode = "SECR-ET99"

	t.Run("pair error leaks phone", func(t *testing.T) {
		qrCh := make(chan whatsmeow.QRChannelItem, 2)
		fake := &fakePairClient{
			qrChan:  qrCh,
			pairErr: errString("iq rejected for jid=" + secretPhone + "@s.whatsapp.net"),
			onConnect: func(f *fakePairClient) {
				qrCh <- whatsmeow.QRChannelItem{Event: whatsmeow.QRChannelEventCode, Code: "qr-1"}
			},
		}
		sink := &recordingWriteCloser{}
		_, err := runPairPhoneOnce(context.Background(), fake, secretPhone, sink, 5*time.Second)
		if err == nil {
			t.Fatal("expected error, got nil")
		}
		if strings.Contains(err.Error(), secretPhone) {
			t.Errorf("error leaked phone number: %v", err)
		}
	})

	t.Run("sink error leaks code", func(t *testing.T) {
		qrCh := make(chan whatsmeow.QRChannelItem, 2)
		fake := &fakePairClient{
			qrChan:   qrCh,
			pairCode: secretCode,
			onConnect: func(f *fakePairClient) {
				qrCh <- whatsmeow.QRChannelItem{Event: whatsmeow.QRChannelEventCode, Code: "qr-1"}
			},
		}
		sink := &recordingWriteCloser{writeErr: errString("write failed for " + secretCode)}
		_, err := runPairPhoneOnce(context.Background(), fake, secretPhone, sink, 5*time.Second)
		if err == nil {
			t.Fatal("expected error, got nil")
		}
		if strings.Contains(err.Error(), secretCode) || strings.Contains(err.Error(), secretPhone) {
			t.Errorf("error leaked secret: %v", err)
		}
	})
}

type errString string

func (e errString) Error() string { return string(e) }

func TestValidatePairPhoneFlags(t *testing.T) {
	if err := validatePairPhoneFlags(false, -1); err != nil {
		t.Errorf("default flags should be valid, got %v", err)
	}
	if err := validatePairPhoneFlags(false, 3); err == nil {
		t.Error("expected error when --pair-code-fd is set without --pair-phone-once")
	}
	for _, badFD := range []int{-1, 0, 1, 2} {
		if err := validatePairPhoneFlags(true, badFD); err == nil {
			t.Errorf("expected error for --pair-code-fd=%d", badFD)
		}
	}
	if err := validatePairPhoneFlags(true, 3); err != nil {
		t.Errorf("expected --pair-phone-once --pair-code-fd=3 to be valid, got %v", err)
	}
}

func TestNormalizePairPhone(t *testing.T) {
	valid := map[string]string{
		"447700900123":                     "447700900123",
		"+44 7700-900123\n":                "447700900123",
		"447700900123@s.whatsapp.net":      "447700900123",
		" 447700900123:12@s.whatsapp.net ": "447700900123",
	}
	for in, want := range valid {
		got, err := normalizePairPhone(in)
		if err != nil {
			t.Errorf("normalizePairPhone(%q) error = %v, want %q", in, err, want)
		} else if got != want {
			t.Errorf("normalizePairPhone(%q) = %q, want %q", in, got, want)
		}
	}

	invalid := []string{
		"",
		"   ",
		"07700900123",
		"123456",
		"123456789@lid",
		"120363000000@g.us",
		"not-a-number",
	}
	for _, in := range invalid {
		got, err := normalizePairPhone(in)
		if err == nil {
			t.Errorf("normalizePairPhone(%q) = %q, want error", in, got)
			continue
		}
		trimmed := strings.TrimSpace(in)
		if trimmed != "" && strings.Contains(err.Error(), trimmed) {
			t.Errorf("normalizePairPhone error leaked input %q: %v", trimmed, err)
		}
	}
}

func TestExecutePairPhoneCLISilenceAndOutcomes(t *testing.T) {
	const secretPhone = "447700900123"
	const secretCode = "PAIR-4321"

	cases := []struct {
		name       string
		finalEvt   whatsmeow.QRChannelItem
		wantCode   int
		wantStdout string
	}{
		{name: "paired", finalEvt: whatsmeow.QRChannelSuccess, wantCode: 0, wantStdout: "paired\n"},
		{name: "expired", finalEvt: whatsmeow.QRChannelTimeout, wantCode: 1, wantStdout: "expired\n"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			qrCh := make(chan whatsmeow.QRChannelItem, 4)
			fake := &fakePairClient{
				qrChan:   qrCh,
				pairCode: secretCode,
				onConnect: func(f *fakePairClient) {
					go func() {
						qrCh <- whatsmeow.QRChannelItem{Event: whatsmeow.QRChannelEventCode, Code: "qr-1"}
						qrCh <- tc.finalEvt
						close(qrCh)
					}()
				},
			}
			cleanedUp := false
			sink := &recordingWriteCloser{}
			var stdout, stderr bytes.Buffer

			rc := executePairPhoneCLI(
				context.Background(),
				3,
				strings.NewReader(secretPhone+"@s.whatsapp.net\n"),
				&stdout,
				&stderr,
				func(_ context.Context) (pairPhoneClient, func() error, error) {
					return fake, func() error { cleanedUp = true; return nil }, nil
				},
				func(fd int) (io.WriteCloser, error) {
					if fd != 3 {
						t.Fatalf("unexpected fd %d", fd)
					}
					return sink, nil
				},
			)

			if rc != tc.wantCode {
				t.Errorf("exit code = %d, want %d (stderr=%q)", rc, tc.wantCode, stderr.String())
			}
			if stdout.String() != tc.wantStdout {
				t.Errorf("stdout = %q, want %q", stdout.String(), tc.wantStdout)
			}
			if stderr.Len() != 0 {
				t.Errorf("stderr = %q, want empty", stderr.String())
			}
			if sink.buf.String() != secretCode+"\n" {
				t.Errorf("sink = %q, want %q", sink.buf.String(), secretCode+"\n")
			}
			if strings.Contains(stdout.String(), secretCode) || strings.Contains(stderr.String(), secretCode) {
				t.Errorf("pairing code leaked to stdout/stderr")
			}
			if strings.Contains(stdout.String(), secretPhone) || strings.Contains(stderr.String(), secretPhone) {
				t.Errorf("phone number leaked to stdout/stderr")
			}
			if !cleanedUp {
				t.Errorf("cleanup was not called")
			}
		})
	}
}

func TestExecutePairPhoneCLIRejectsStdioFDWithoutConnecting(t *testing.T) {
	openCalled := false
	var stdout, stderr bytes.Buffer

	rc := executePairPhoneCLI(
		context.Background(),
		1,
		strings.NewReader("447700900123\n"),
		&stdout,
		&stderr,
		func(_ context.Context) (pairPhoneClient, func() error, error) {
			openCalled = true
			return nil, nil, nil
		},
		func(_ int) (io.WriteCloser, error) {
			t.Fatal("openCodeSink must not be called for fd <= 2")
			return nil, nil
		},
	)

	if rc != 2 {
		t.Errorf("exit code = %d, want 2", rc)
	}
	if openCalled {
		t.Error("client opener should not be called when fd is invalid")
	}
	if stdout.Len() != 0 {
		t.Errorf("stdout = %q, want empty", stdout.String())
	}
	if stderr.Len() == 0 {
		t.Error("expected diagnostic error on stderr")
	}
}

func TestOpenWhatsmeowPairClientUsesNoopLogAndDisablesLoginAutoReconnect(t *testing.T) {
	dir := t.TempDir()
	dbPath := dir + "/whatsapp.db"

	adapter, cleanup, err := openWhatsmeowPairClient(context.Background(), dbPath, 50*time.Millisecond)
	if err != nil {
		t.Fatalf("openWhatsmeowPairClient failed: %v", err)
	}
	defer func() {
		if closeErr := cleanup(); closeErr != nil {
			t.Errorf("cleanup failed: %v", closeErr)
		}
	}()

	wmAdapter, ok := adapter.(*whatsmeowPairClient)
	if !ok {
		t.Fatalf("expected *whatsmeowPairClient, got %T", adapter)
	}
	if !wmAdapter.client.DisableLoginAutoReconnect {
		t.Error("DisableLoginAutoReconnect = false, want true")
	}
	if wmAdapter.client.Log != waLog.Noop {
		t.Errorf("client.Log = %T, want waLog.Noop", wmAdapter.client.Log)
	}
	if wmAdapter.HasDeviceID() {
		t.Error("fresh store should not have a device ID")
	}

	// WaitPostPair returns promptly when ManualLoginReconnect fires.
	wmAdapter.manualReconnectCh <- struct{}{}
	start := time.Now()
	wmAdapter.WaitPostPair(context.Background())
	if elapsed := time.Since(start); elapsed > 25*time.Millisecond {
		t.Errorf("WaitPostPair took %v with signal ready, want immediate return", elapsed)
	}

	// WaitPostPair also returns after the bounded grace timeout when no 515 arrives.
	start = time.Now()
	wmAdapter.WaitPostPair(context.Background())
	if elapsed := time.Since(start); elapsed < 40*time.Millisecond {
		t.Errorf("WaitPostPair returned after %v, expected ~50ms grace", elapsed)
	}
}

func TestOpenPairCodeFDWritesOnlyToPipe(t *testing.T) {
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatalf("os.Pipe failed: %v", err)
	}
	defer func() { _ = r.Close() }()

	dupFD, err := syscall.Dup(int(w.Fd()))
	_ = w.Close()
	if err != nil {
		t.Fatalf("syscall.Dup failed: %v", err)
	}
	sink, err := openPairCodeFD(dupFD)
	if err != nil {
		_ = syscall.Close(dupFD)
		t.Fatalf("openPairCodeFD failed: %v", err)
	}
	if _, err := io.WriteString(sink, "PIPE-7777\n"); err != nil {
		_ = sink.Close()
		t.Fatalf("write failed: %v", err)
	}
	if err := sink.Close(); err != nil {
		t.Fatalf("close failed: %v", err)
	}
	got, err := io.ReadAll(r)
	if err != nil {
		t.Fatalf("read failed: %v", err)
	}
	if string(got) != "PIPE-7777\n" {
		t.Errorf("pipe read = %q, want %q", string(got), "PIPE-7777\n")
	}
}

func TestExecutePairPhoneCLIFailsWhenCleanupFails(t *testing.T) {
	const secretPhone = "447700900123"
	const secretCode = "CLEN-4321"

	qrCh := make(chan whatsmeow.QRChannelItem, 4)
	fake := &fakePairClient{
		qrChan:   qrCh,
		pairCode: secretCode,
		onConnect: func(f *fakePairClient) {
			go func() {
				qrCh <- whatsmeow.QRChannelItem{Event: whatsmeow.QRChannelEventCode, Code: "qr-1"}
				qrCh <- whatsmeow.QRChannelSuccess
				close(qrCh)
			}()
		},
	}
	sink := &recordingWriteCloser{}
	var stdout, stderr bytes.Buffer

	rc := executePairPhoneCLI(
		context.Background(),
		3,
		strings.NewReader(secretPhone+"\n"),
		&stdout,
		&stderr,
		func(_ context.Context) (pairPhoneClient, func() error, error) {
			return fake, func() error { return errString("failed closing whatsapp.db for " + secretPhone) }, nil
		},
		func(_ int) (io.WriteCloser, error) { return sink, nil },
	)

	if rc != 2 {
		t.Errorf("exit code = %d, want 2 on cleanup failure", rc)
	}
	if stdout.Len() != 0 {
		t.Errorf("stdout = %q, want empty on cleanup failure", stdout.String())
	}
	if stderr.Len() == 0 {
		t.Error("expected cleanup error on stderr")
	}
	if strings.Contains(stderr.String(), secretPhone) || strings.Contains(stderr.String(), secretCode) {
		t.Errorf("stderr leaked secret: %q", stderr.String())
	}
}

func TestRunPairPhoneOnceKeepsCodeSinkOpenDuringWindowAndClosesBeforeCleanup(t *testing.T) {
	qrCh := make(chan whatsmeow.QRChannelItem, 4)
	sink := &recordingWriteCloser{}
	sinkOpenDuringWindow := false
	sinkClosedAtCleanup := false

	fake := &fakePairClient{
		qrChan:   qrCh,
		pairCode: "HOLD-1234",
		onConnect: func(f *fakePairClient) {
			go func() {
				qrCh <- whatsmeow.QRChannelItem{Event: whatsmeow.QRChannelEventCode, Code: "qr-1"}
			}()
		},
		onPair: func(f *fakePairClient) {
			go func() {
				// Wait briefly until runPairPhoneOnce writes the code to sink while
				// still listening on qrCh.
				deadline := time.Now().Add(time.Second)
				for time.Now().Before(deadline) {
					if sink.len() > 0 {
						sinkOpenDuringWindow = !sink.isClosed()
						break
					}
					time.Sleep(time.Millisecond)
				}
				qrCh <- whatsmeow.QRChannelTimeout
				close(qrCh)
			}()
		},
	}

	var stdout, stderr bytes.Buffer
	rc := executePairPhoneCLI(
		context.Background(),
		3,
		strings.NewReader("447700900123\n"),
		&stdout,
		&stderr,
		func(_ context.Context) (pairPhoneClient, func() error, error) {
			return fake, func() error {
				sinkClosedAtCleanup = sink.isClosed()
				return nil
			}, nil
		},
		func(_ int) (io.WriteCloser, error) { return sink, nil },
	)

	if rc != 1 || stdout.String() != "expired\n" {
		t.Fatalf("got rc=%d stdout=%q stderr=%q, want rc=1 stdout=expired", rc, stdout.String(), stderr.String())
	}
	if !sinkOpenDuringWindow {
		t.Error("code sink was closed while login window was still open; want open until window closes")
	}
	if !sinkClosedAtCleanup {
		t.Error("code sink was still open when cleanup started; want closed before cleanup")
	}
}

func TestRunPairPhoneOnceFailsOnSinkCloseErrorAcrossOutcomes(t *testing.T) {
	const secretPhone = "447700900123"
	const secretCode = "CLOS-9999"

	cases := []struct {
		name          string
		safetyTimeout time.Duration
		afterPair     func(qrCh chan whatsmeow.QRChannelItem)
	}{
		{
			name:          "safety_timeout_expiry",
			safetyTimeout: 30 * time.Millisecond,
			afterPair:     func(_ chan whatsmeow.QRChannelItem) {},
		},
		{
			name:          "qr_channel_closed_expiry",
			safetyTimeout: 5 * time.Second,
			afterPair: func(qrCh chan whatsmeow.QRChannelItem) {
				close(qrCh)
			},
		},
		{
			name:          "qr_channel_timeout_expiry",
			safetyTimeout: 5 * time.Second,
			afterPair: func(qrCh chan whatsmeow.QRChannelItem) {
				qrCh <- whatsmeow.QRChannelTimeout
				close(qrCh)
			},
		},
		{
			name:          "paired_success",
			safetyTimeout: 5 * time.Second,
			afterPair: func(qrCh chan whatsmeow.QRChannelItem) {
				qrCh <- whatsmeow.QRChannelSuccess
				close(qrCh)
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			qrCh := make(chan whatsmeow.QRChannelItem, 4)
			fake := &fakePairClient{
				qrChan:   qrCh,
				pairCode: secretCode,
				onConnect: func(_ *fakePairClient) {
					go func() {
						qrCh <- whatsmeow.QRChannelItem{Event: whatsmeow.QRChannelEventCode, Code: "qr-1"}
					}()
				},
				onPair: func(_ *fakePairClient) {
					go tc.afterPair(qrCh)
				},
			}
			sink := &recordingWriteCloser{
				closeErr: errString("close failed for " + secretCode + " " + secretPhone),
			}

			outcome, err := runPairPhoneOnce(context.Background(), fake, secretPhone, sink, tc.safetyTimeout)
			if err == nil {
				t.Fatalf("expected error on sink close failure, got outcome=%q", outcome)
			}
			if outcome != "" {
				t.Errorf("outcome = %q, want empty on sink close error", outcome)
			}
			if !strings.Contains(err.Error(), "failed to close pairing code sink") {
				t.Errorf("unexpected error message: %v", err)
			}
			if strings.Contains(err.Error(), secretCode) || strings.Contains(err.Error(), secretPhone) {
				t.Errorf("sink close error leaked secret: %v", err)
			}
		})
	}
}

type recordingLogger struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (l *recordingLogger) write(msg string, args ...any) {
	l.mu.Lock()
	defer l.mu.Unlock()
	_, _ = fmt.Fprintf(&l.buf, msg+"\n", args...)
}

func (l *recordingLogger) Warnf(msg string, args ...any)  { l.write(msg, args...) }
func (l *recordingLogger) Errorf(msg string, args ...any) { l.write(msg, args...) }
func (l *recordingLogger) Infof(msg string, args ...any)  { l.write(msg, args...) }
func (l *recordingLogger) Debugf(msg string, args ...any) { l.write(msg, args...) }
func (l *recordingLogger) Sub(_ string) waLog.Logger      { return l }

func TestHandleHistorySyncAndHandleMessageRedactPairingCodeFromLogs(t *testing.T) {
	t.Setenv("WEBHOOK_ENABLED", "false")

	const secretCode = "ZXCV-9876"
	pairMsg := "WhatsApp link code for your personal bridge: " + secretCode + "\n\nSteps on your phone:\nWhatsApp > Linked devices > Link a device > Link with phone number instead"
	chatJID := "447700900111@s.whatsapp.net"

	t.Run("history sync", func(t *testing.T) {
		ms := newTestMessageStore(t)
		client := newTestClient(&mockLIDStore{})
		recLog := &recordingLogger{}

		historySync := &events.HistorySync{
			Data: &waHistorySync.HistorySync{
				Conversations: []*waHistorySync.Conversation{
					{
						ID: proto.String(chatJID),
						Messages: []*waHistorySync.HistorySyncMsg{
							{
								Message: &waWeb.WebMessageInfo{
									Key: &waCommon.MessageKey{
										RemoteJID: proto.String(chatJID),
										ID:        proto.String("hist-pair-1"),
										FromMe:    proto.Bool(false),
									},
									MessageTimestamp: proto.Uint64(uint64(time.Now().Unix())),
									Message: &waProto.Message{
										Conversation: proto.String(pairMsg),
									},
								},
							},
						},
					},
				},
			},
		}

		handleHistorySync(client, ms, historySync, recLog)

		logged := recLog.buf.String()
		if strings.Contains(logged, secretCode) {
			t.Errorf("history sync log leaked pairing code: %s", logged)
		}
		if !strings.Contains(logged, "[redacted-pair-code]") {
			t.Errorf("expected redacted placeholder in history sync log, got: %s", logged)
		}
	})

	t.Run("live message", func(t *testing.T) {
		ms := newTestMessageStore(t)
		client := newTestClient(&mockLIDStore{})
		recLog := &recordingLogger{}

		origStdout := os.Stdout
		r, w, err := os.Pipe()
		if err != nil {
			t.Fatalf("os.Pipe failed: %v", err)
		}
		os.Stdout = w
		defer func() { os.Stdout = origStdout }()

		msg := &events.Message{
			Info: types.MessageInfo{
				MessageSource: types.MessageSource{
					Chat:   types.NewJID("447700900111", types.DefaultUserServer),
					Sender: types.NewJID("447700900111", types.DefaultUserServer),
				},
				ID:        "live-pair-1",
				Timestamp: time.Now(),
			},
			Message: &waProto.Message{
				Conversation: proto.String(pairMsg),
			},
		}

		handleMessage(client, ms, msg, recLog)
		_ = w.Close()
		outBytes, readErr := io.ReadAll(r)
		_ = r.Close()
		if readErr != nil {
			t.Fatalf("read captured stdout failed: %v", readErr)
		}

		captured := string(outBytes) + recLog.buf.String()
		if strings.Contains(captured, secretCode) {
			t.Errorf("handleMessage log leaked pairing code: %s", captured)
		}
		if !strings.Contains(captured, "[redacted-pair-code]") {
			t.Errorf("expected redacted placeholder in handleMessage stdout, got: %s", captured)
		}
	})
}

// One run asks for and hands over at most one code, and says paired only when
// WhatsApp reported success, in every order the login events can arrive.
func TestRunPairPhoneOnceIssuesAtMostOneCodeInEveryEventOrder(t *testing.T) {
	const maxEvents = 6
	kinds := []struct {
		name string
		item whatsmeow.QRChannelItem
	}{
		{"code", whatsmeow.QRChannelItem{Event: whatsmeow.QRChannelEventCode, Code: "qr"}},
		{"success", whatsmeow.QRChannelSuccess},
		{"timeout", whatsmeow.QRChannelTimeout},
		{"error", whatsmeow.QRChannelItem{Event: whatsmeow.QRChannelEventError, Error: fmt.Errorf("refused")}},
		{"unexpected", whatsmeow.QRChannelScannedWithoutMultidevice},
	}

	var check func(order []int)
	check = func(order []int) {
		ending, wantCodes := "closed", 0
		names := make([]string, 0, len(order))
		qrCh := make(chan whatsmeow.QRChannelItem, len(order))
		for _, k := range order {
			names = append(names, kinds[k].name)
			qrCh <- kinds[k].item
			if ending != "closed" {
				continue
			}
			if kinds[k].name == "code" {
				wantCodes = 1
			} else {
				ending = kinds[k].name
			}
		}
		close(qrCh)

		wantOutcome := pairOutcome("")
		switch {
		case ending == "success":
			wantOutcome = "paired"
		case wantCodes == 1 && (ending == "timeout" || ending == "closed"):
			wantOutcome = "expired"
		}

		fake := &fakePairClient{qrChan: qrCh, pairCode: "ABCD-1234"}
		sink := &recordingWriteCloser{}
		outcome, err := runPairPhoneOnce(context.Background(), fake, "447700900123", sink, time.Minute)
		if fake.pairCalls != wantCodes {
			t.Fatalf("%v: asked for %d codes, want %d", names, fake.pairCalls, wantCodes)
		}
		if got := strings.Count(sink.buf.String(), "ABCD-1234"); got != wantCodes {
			t.Fatalf("%v: handed over %d codes, want %d", names, got, wantCodes)
		}
		if outcome != wantOutcome || (err == nil) != (wantOutcome != "") {
			t.Fatalf("%v: outcome = %q, err = %v, want outcome %q", names, outcome, err, wantOutcome)
		}

		if len(order) == maxEvents {
			return
		}
		for k := range kinds {
			check(append(order[:len(order):len(order)], k))
		}
	}
	check(nil)
}
