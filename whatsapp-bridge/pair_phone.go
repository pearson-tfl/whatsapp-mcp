package main

import (
	"bufio"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"time"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/store/sqlstore"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	waLog "go.mau.fi/whatsmeow/util/log"
)

type pairOutcome string

const (
	pairOutcomePaired  pairOutcome = "paired"
	pairOutcomeExpired pairOutcome = "expired"

	pairPhoneClientType  = whatsmeow.PairClientChrome
	pairPhoneDisplayName = "Chrome (Linux)"

	// WhatsApp's login websocket runs out of QR codes after ~160s (60s + 5*20s).
	// The safety deadline sits well past that so whatsmeow's own timeout drives
	// normal expiry, while preventing an indefinite hang on a silently dead socket.
	defaultPairSafetyTimeout = 210 * time.Second
	defaultPostPairGrace     = 5 * time.Second
)

type pairPhoneClient interface {
	HasDeviceID() bool
	GetQRChannel(ctx context.Context) (<-chan whatsmeow.QRChannelItem, error)
	Connect() error
	PairPhone(ctx context.Context, phone string, showPushNotification bool, clientType whatsmeow.PairClientType, clientDisplayName string) (string, error)
	WaitPostPair(ctx context.Context)
	Disconnect()
}

type whatsmeowPairClient struct {
	client            *whatsmeow.Client
	manualReconnectCh chan struct{}
	handlerID         uint32
	postPairGrace     time.Duration
}

func openWhatsmeowPairClient(ctx context.Context, dbPath string, postPairGrace time.Duration) (pairPhoneClient, func() error, error) {
	if err := os.MkdirAll(filepath.Dir(dbPath), 0o755); err != nil {
		return nil, nil, fmt.Errorf("failed to create store directory: %w", err)
	}
	dsn := fmt.Sprintf("file:%s?_foreign_keys=on", dbPath)
	container, err := sqlstore.New(ctx, "sqlite3", dsn, waLog.Noop)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to open WhatsApp session store: %w", err)
	}

	deviceStore, err := container.GetFirstDevice(ctx)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			deviceStore = container.NewDevice()
		} else {
			_ = container.Close()
			return nil, nil, fmt.Errorf("failed to load WhatsApp device store: %w", err)
		}
	}

	// Silence all whatsmeow logging in one-shot pairing-code mode so neither
	// QR tokens, phone numbers, nor pairing metadata reach stdout/stderr logs.
	client := whatsmeow.NewClient(deviceStore, waLog.Noop)
	if client == nil {
		_ = container.Close()
		return nil, nil, errors.New("failed to create WhatsApp client")
	}
	// Do not auto-reconnect on server 515 right after pairing; let the
	// long-lived bridge service open the first authenticated session so
	// HistorySync lands in its full MessageStore.
	client.DisableLoginAutoReconnect = true

	manualReconnectCh := make(chan struct{}, 1)
	handlerID := client.AddEventHandler(func(evt any) {
		if _, ok := evt.(*events.ManualLoginReconnect); ok {
			select {
			case manualReconnectCh <- struct{}{}:
			default:
			}
		}
	})

	adapter := &whatsmeowPairClient{
		client:            client,
		manualReconnectCh: manualReconnectCh,
		handlerID:         handlerID,
		postPairGrace:     postPairGrace,
	}
	cleanup := func() error {
		client.RemoveEventHandler(handlerID)
		return container.Close()
	}
	return adapter, cleanup, nil
}

func (c *whatsmeowPairClient) HasDeviceID() bool {
	return c.client.Store.ID != nil
}

func (c *whatsmeowPairClient) GetQRChannel(ctx context.Context) (<-chan whatsmeow.QRChannelItem, error) {
	return c.client.GetQRChannel(ctx)
}

func (c *whatsmeowPairClient) Connect() error {
	return c.client.Connect()
}

func (c *whatsmeowPairClient) PairPhone(ctx context.Context, phone string, showPushNotification bool, clientType whatsmeow.PairClientType, clientDisplayName string) (string, error) {
	return c.client.PairPhone(ctx, phone, showPushNotification, clientType, clientDisplayName)
}

func (c *whatsmeowPairClient) WaitPostPair(ctx context.Context) {
	grace := c.postPairGrace
	if grace <= 0 {
		grace = defaultPostPairGrace
	}
	timer := time.NewTimer(grace)
	defer timer.Stop()
	select {
	case <-c.manualReconnectCh:
	case <-timer.C:
	case <-ctx.Done():
	}
}

func (c *whatsmeowPairClient) Disconnect() {
	c.client.Disconnect()
}

func validatePairPhoneFlags(pairOnce bool, codeFD int) error {
	if !pairOnce {
		if codeFD >= 0 {
			return errors.New("--pair-code-fd requires --pair-phone-once")
		}
		return nil
	}
	if codeFD < 3 {
		return errors.New("--pair-code-fd must be >= 3 (stdout/stderr are forbidden for pairing codes)")
	}
	return nil
}

func normalizePairPhone(raw string) (string, error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return "", errors.New("phone number is required on stdin for --pair-phone-once")
	}
	if idx := strings.IndexByte(s, '@'); idx >= 0 {
		domain := strings.ToLower(strings.TrimSpace(s[idx+1:]))
		if domain != types.DefaultUserServer {
			return "", errors.New("phone JID must use @s.whatsapp.net (non-phone JIDs cannot pair by phone code)")
		}
		s = s[:idx]
		if colon := strings.IndexByte(s, ':'); colon >= 0 {
			s = s[:colon]
		}
	}
	var digits strings.Builder
	for _, r := range s {
		switch {
		case r >= '0' && r <= '9':
			digits.WriteRune(r)
		case r == '+' || r == ' ' || r == '-' || r == '(' || r == ')':
			continue
		default:
			return "", errors.New("phone number contains unsupported characters")
		}
	}
	phone := digits.String()
	if len(phone) <= 6 {
		return "", errors.New("phone number is too short")
	}
	if strings.HasPrefix(phone, "0") {
		return "", errors.New("phone number must be in international format without a leading 0")
	}
	return phone, nil
}

func readPairPhoneFromStdin(r io.Reader) (string, error) {
	if r == nil {
		return "", errors.New("phone number is required on stdin for --pair-phone-once")
	}
	scanner := bufio.NewScanner(io.LimitReader(r, 256))
	if !scanner.Scan() {
		if err := scanner.Err(); err != nil {
			return "", fmt.Errorf("failed to read phone number from stdin: %w", err)
		}
		return "", errors.New("phone number is required on stdin for --pair-phone-once")
	}
	return normalizePairPhone(scanner.Text())
}

func openPairCodeFD(fd int) (io.WriteCloser, error) {
	if fd < 3 {
		return nil, errors.New("--pair-code-fd must be >= 3 (stdout/stderr are forbidden for pairing codes)")
	}
	f := os.NewFile(uintptr(fd), "pair-code-fd")
	if f == nil {
		return nil, errors.New("invalid --pair-code-fd file descriptor")
	}
	if _, err := f.Stat(); err != nil {
		_ = f.Close()
		return nil, fmt.Errorf("invalid --pair-code-fd %d: %w", fd, err)
	}
	return f, nil
}

var (
	pairCodeHyphenRe  = regexp.MustCompile(`\b[A-Za-z0-9]{4}-[A-Za-z0-9]{4}\b`)
	pairCodeCompactRe = regexp.MustCompile(`(?i)((?:link|pairing)\s+code[^:\n]*:\s*)[A-Za-z0-9]{8}\b`)
)

// redactPairingCodeForLog scrubs 8-character WhatsApp pairing codes from
// pairing-code chat messages before they are written to bridge stdout/logs.
func redactPairingCodeForLog(content string) string {
	lower := strings.ToLower(content)
	if !strings.Contains(lower, "link code") &&
		!strings.Contains(lower, "pairing code") &&
		!strings.Contains(lower, "link with phone number") {
		return content
	}
	redacted := pairCodeHyphenRe.ReplaceAllString(content, "[redacted-pair-code]")
	return pairCodeCompactRe.ReplaceAllString(redacted, "${1}[redacted-pair-code]")
}

func sanitizePairError(err error, secrets ...string) error {
	if err == nil {
		return nil
	}
	msg := err.Error()
	for _, s := range secrets {
		if s == "" {
			continue
		}
		msg = strings.ReplaceAll(msg, s, "[redacted]")
		compact := strings.ReplaceAll(s, "-", "")
		if compact != "" && compact != s {
			msg = strings.ReplaceAll(msg, compact, "[redacted]")
		}
	}
	return errors.New(msg)
}

func runPairPhoneOnce(ctx context.Context, cli pairPhoneClient, phone string, codeSink io.WriteCloser, safetyTimeout time.Duration) (pairOutcome, error) {
	if cli == nil {
		return "", errors.New("pairing client is nil")
	}
	if codeSink == nil {
		return "", errors.New("pairing code sink is nil")
	}
	if cli.HasDeviceID() {
		return "", errors.New("store already contains a paired device; clear whatsapp.db session before pairing")
	}

	runCtx := ctx
	var cancel context.CancelFunc
	if safetyTimeout > 0 {
		runCtx, cancel = context.WithTimeout(ctx, safetyTimeout)
		defer cancel()
	}

	qrChan, err := cli.GetQRChannel(runCtx)
	if err != nil {
		return "", sanitizePairError(fmt.Errorf("failed to initialize QR channel: %w", err), phone)
	}
	if err := cli.Connect(); err != nil {
		return "", sanitizePairError(fmt.Errorf("failed to connect to WhatsApp: %w", err), phone)
	}
	defer cli.Disconnect()

	codeRequested := false
	issuedCode := ""
	sinkClosed := false
	closeSink := func() error {
		if sinkClosed || codeSink == nil {
			return nil
		}
		sinkClosed = true
		return codeSink.Close()
	}
	defer func() { _ = closeSink() }()

	for {
		select {
		case <-runCtx.Done():
			if codeRequested && errors.Is(runCtx.Err(), context.DeadlineExceeded) && ctx.Err() == nil {
				if closeErr := closeSink(); closeErr != nil {
					return "", sanitizePairError(fmt.Errorf("failed to close pairing code sink: %w", closeErr), phone, issuedCode)
				}
				return pairOutcomeExpired, nil
			}
			return "", sanitizePairError(runCtx.Err(), phone, issuedCode)
		case evt, ok := <-qrChan:
			if !ok {
				if codeRequested {
					if closeErr := closeSink(); closeErr != nil {
						return "", sanitizePairError(fmt.Errorf("failed to close pairing code sink: %w", closeErr), phone, issuedCode)
					}
					return pairOutcomeExpired, nil
				}
				return "", errors.New("login channel closed before a pairing code was requested")
			}
			switch evt.Event {
			case whatsmeow.QRChannelEventCode:
				if codeRequested {
					continue
				}
				codeRequested = true
				code, pairErr := cli.PairPhone(runCtx, phone, true, pairPhoneClientType, pairPhoneDisplayName)
				if pairErr != nil {
					return "", sanitizePairError(fmt.Errorf("PairPhone request failed: %w", pairErr), phone)
				}
				code = strings.TrimSpace(code)
				if code == "" {
					return "", errors.New("PairPhone returned an empty pairing code")
				}
				issuedCode = code
				// Keep codeSink open while the login window remains active;
				// closing it on return signals window closure to the runner
				// before session-store cleanup runs.
				if _, writeErr := io.WriteString(codeSink, code+"\n"); writeErr != nil {
					return "", sanitizePairError(fmt.Errorf("failed to deliver pairing code: %w", writeErr), phone, issuedCode)
				}
			case whatsmeow.QRChannelSuccess.Event:
				if closeErr := closeSink(); closeErr != nil {
					return "", sanitizePairError(fmt.Errorf("failed to close pairing code sink: %w", closeErr), phone, issuedCode)
				}
				cli.WaitPostPair(runCtx)
				return pairOutcomePaired, nil
			case whatsmeow.QRChannelTimeout.Event:
				if codeRequested {
					if closeErr := closeSink(); closeErr != nil {
						return "", sanitizePairError(fmt.Errorf("failed to close pairing code sink: %w", closeErr), phone, issuedCode)
					}
					return pairOutcomeExpired, nil
				}
				return "", errors.New("login socket timed out before a pairing code was requested")
			case whatsmeow.QRChannelEventError:
				if evt.Error != nil {
					return "", sanitizePairError(fmt.Errorf("pairing failed: %w", evt.Error), phone, issuedCode)
				}
				return "", errors.New("pairing failed")
			default:
				return "", fmt.Errorf("unexpected pairing event: %s", evt.Event)
			}
		}
	}
}

func executePairPhoneCLI(
	ctx context.Context,
	codeFD int,
	phoneIn io.Reader,
	stdout io.Writer,
	stderr io.Writer,
	openClient func(ctx context.Context) (pairPhoneClient, func() error, error),
	openSink func(fd int) (io.WriteCloser, error),
) int {
	if err := validatePairPhoneFlags(true, codeFD); err != nil {
		_, _ = fmt.Fprintln(stderr, err.Error())
		return 2
	}
	phone, err := readPairPhoneFromStdin(phoneIn)
	if err != nil {
		_, _ = fmt.Fprintln(stderr, err.Error())
		return 2
	}
	sink, err := openSink(codeFD)
	if err != nil {
		_, _ = fmt.Fprintln(stderr, sanitizePairError(err, phone).Error())
		return 2
	}
	cli, cleanup, err := openClient(ctx)
	if err != nil {
		_ = sink.Close()
		_, _ = fmt.Fprintln(stderr, sanitizePairError(err, phone).Error())
		return 2
	}

	outcome, runErr := runPairPhoneOnce(ctx, cli, phone, sink, defaultPairSafetyTimeout)
	var cleanupErr error
	if cleanup != nil {
		cleanupErr = cleanup()
	}
	if runErr != nil {
		if cleanupErr != nil {
			runErr = fmt.Errorf("%w; cleanup failed: %v", runErr, cleanupErr)
		}
		_, _ = fmt.Fprintln(stderr, sanitizePairError(runErr, phone).Error())
		return 2
	}
	if cleanupErr != nil {
		_, _ = fmt.Fprintln(stderr, sanitizePairError(fmt.Errorf("failed to close pairing session store: %w", cleanupErr), phone).Error())
		return 2
	}
	_, _ = fmt.Fprintln(stdout, string(outcome))
	if outcome == pairOutcomePaired {
		return 0
	}
	return 1
}
