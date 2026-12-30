package bridge

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"xboxpipe/internal/transport"
	"xboxpipe/internal/xal"
	"xboxpipe/internal/xhome"
)

func TestTrayProvision(t *testing.T) {
	for _, tc := range []struct {
		name                string
		power, state, check string
		wantPlays           int
		wantErr             error
	}{
		{"warm stall", "On", "Provisioning", "On", 2, nil},
		{"empty polls", "On", "", "On", 2, nil},
		{"server failure", "On", "Failed", "On", 2, nil},
		{"cold boot", "ConnectedStandby", "Provisioning", "", 1, nil},
		{"queued", "On", "WaitingForResources", "", 1, nil},
		{"disabled retry", "On", "Provisioning", "", 1, nil},
		{"sleep during setup", "On", "Provisioning", "ConnectedStandby", 1, errStreamUnavailable},
		{"unavailable status", "On", "Provisioning", "error", 1, errStreamUnavailable},
		{"other console", "On", "Provisioning", "missing", 1, errStreamUnavailable},
		{"cleanup failure", "On", "Provisioning", "", 1, errStreamUnavailable},
		{"retry failed", "On", "Failed", "On", 2, errStreamUnavailable},
		{"agent timeout after stall", "On", "Provisioning", "On", 2, xhome.ErrStreamingServiceTimeout},
		{"retry service error", "On", "Failed", "On", 2, errStreamUnavailable},
		{"retry stalled", "On", "Provisioning", "On", 2, errStreamUnavailable},
		{"cancel", "On", "Provisioning", "", 1, context.Canceled},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
				defer cancel()
				var diagnostics strings.Builder
				b := &Controller{opts: Options{Tray: true, Reconnect: tc.name != "disabled retry", Diagnostics: log.New(&diagnostics, "", 0)}}
				start := time.Now()
				plays, deletes, checks := 0, 0, 0
				var progress time.Duration
				b.OnChange(func() {
					s := b.State()
					if s.Status == Preparing {
						progress = s.StreamWait
						if s.ConsoleStatus.Power != tc.power {
							t.Fatal("wrong power state", s.ConsoleStatus.Power)
						}
						if tc.name == "cancel" && progress >= 5*time.Second {
							cancel()
						}
					}
				})
				transport := fakeHTTP(func(r *http.Request) (*http.Response, error) {
					code, body := 200, ""
					switch r.Method + " " + r.URL.Path {
					case "POST /v5/sessions/home/play":
						plays++
						if plays > tc.wantPlays || (plays == 2 && (deletes != 1 || checks != 1)) {
							t.Fatalf("unexpected play %d, cleanup=%d checks=%d", plays, deletes, checks)
						}
						body = fmt.Sprintf(`{"sessionId":"%d","state":"Provisioning"}`, plays)
						if plays == 2 && tc.name == "retry service error" {
							code = 503
						}
					case "GET /v5/sessions/home/1/state":
						state := tc.state
						if time.Since(start) >= 55*time.Second {
							state = "Provisioned"
						}
						body = fmt.Sprintf(`{"state":%q}`, state)
					case "DELETE /v5/sessions/home/1", "DELETE /v5/sessions/home/2":
						deletes++
						if tc.name == "cleanup failure" {
							code = 503
						}
					case "GET /v6/servers/home":
						checks++
						if deletes != 1 || tc.check == "" {
							t.Fatal("unexpected power check")
						}
						body = `{"results":[{"serverId":"other","powerState":"On"}]}`
						if tc.check == "error" {
							code = 503
						} else if tc.check != "missing" {
							body = fmt.Sprintf(`{"results":[{"serverId":"box","powerState":%q}]}`, tc.check)
						}
					case "GET /v5/sessions/home/2/state":
						body = `{"state":"Provisioned"}`
						if tc.name == "agent timeout after stall" {
							body = `{"state":"Failed","errorDetails":{"code":"AgentCommandError","message":"Timed out waiting for Cloud Streaming Service to be ready at private-data"}}`
						}
						if tc.name == "retry failed" {
							body = `{"state":"Failed"}`
						} else if tc.name == "retry stalled" {
							body = `{"state":"Provisioning"}`
						}
					default:
						t.Fatal("unexpected request", r.Method, r.URL.Path)
					}
					return &http.Response{StatusCode: code, Body: io.NopCloser(strings.NewReader(body))}, nil
				})
				conn := &connection{console: xhome.Console{ID: "box", Power: tc.power}, service: &xhome.Client{
					HTTP: &http.Client{Transport: transport}, Base: "https://example.invalid",
					Bearer: func(context.Context, bool) (string, error) { return "test", nil },
				}}
				session, err := b.prepareStream(ctx, conn)
				if !errors.Is(err, tc.wantErr) || (session != nil) != (err == nil) || plays != tc.wantPlays {
					t.Fatalf("plays=%d deletes=%d checks=%d error=%v", plays, deletes, checks, err)
				}
				if tc.name == "warm stall" && (progress != 44*time.Second || time.Since(start) != 45500*time.Millisecond || b.State().Status != Reconnecting) {
					t.Fatalf("progress=%s elapsed=%s status=%s", progress, time.Since(start), b.State().Status)
				}
				if tc.name == "agent timeout after stall" {
					if !errors.Is(err, errStreamUnavailable) || trayError(err) != StreamingServiceTimeoutMessage {
						t.Fatalf("lost terminal timeout: %v", err)
					}
					if !strings.Contains(diagnostics.String(), "xbox_streaming_service_timeout") || strings.Contains(diagnostics.String()+err.Error(), "private-data") {
						t.Fatalf("unexpected diagnostics: %s", diagnostics.String())
					}
				}
				if errors.Is(err, errStreamUnavailable) {
					if retry, _ := b.retrySession(err, false); retry {
						t.Fatal("unbounded outer retry")
					}
				}
			})
		})
	}
}

func TestStreamingServiceRecovery(t *testing.T) {
	for _, tc := range []struct {
		name          string
		plays, starts int
		ready         bool
	}{
		{"slow success", 1, 0, true}, {"service timeout", 2, 1, true}, {"unsupported", 2, 1, true},
		{"second failure", 2, 1, false}, {"asleep", 1, 0, false}, {"sleep during repair", 1, 1, false},
		{"management reports off", 1, 1, false}, {"cleanup failure", 1, 0, false}, {"no reconnect", 1, 0, false},
		{"command 401", 1, 1, false}, {"command 403", 1, 1, false}, {"state 401", 2, 1, true},
		{"generic failure", 2, 0, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
				defer cancel()
				b := &Controller{opts: Options{Tray: true, Reconnect: tc.name != "no reconnect"}}
				start := time.Now()
				var plays, starts, closed, checks int
				client := &xhome.Client{Base: "https://example.invalid", Bearer: func(context.Context, bool) (string, error) { return "test", nil }}
				client.HTTP = &http.Client{Transport: fakeHTTP(func(req *http.Request) (*http.Response, error) {
					code, body := 200, ""
					switch req.Method + " " + req.URL.Path {
					case "POST /v5/sessions/home/play":
						plays++
						if plays > tc.plays || plays == 2 && (closed != 1 || checks != 1+starts) {
							t.Fatal("unexpected session", plays, closed, checks)
						}
						body = fmt.Sprintf(`{"sessionId":"%d","state":"Provisioning"}`, plays)
					case "GET /v5/sessions/home/1/state":
						if time.Since(start) < 34*time.Second {
							body = `{"state":"Provisioning"}`
							break
						}
						body = `{"state":"Failed","errorDetails":{"code":"AgentCommandError","message":"Timed out waiting for Cloud Streaming Service to be ready"}}`
						if tc.name == "slow success" {
							body = `{"state":"Provisioned"}`
						}
						if tc.name == "generic failure" {
							body = `{"state":"Failed"}`
						}
					case "GET /v5/sessions/home/2/state":
						body = `{"state":"Provisioned"}`
						if tc.name == "second failure" {
							body = `{"state":"Failed"}`
						}
					case "DELETE /v5/sessions/home/1", "DELETE /v5/sessions/home/2":
						closed++
						if time.Since(start) < 34*time.Second {
							t.Fatal("agent interrupted")
						}
						if tc.name == "cleanup failure" {
							code = 500
						}
					case "GET /v6/servers/home":
						checks++
						power := "On"
						if tc.name == "asleep" || tc.name == "sleep during repair" && starts > 0 {
							power = "Standby"
						}
						body = fmt.Sprintf(`{"results":[{"serverId":"console","powerState":%q}]}`, power)
					default:
						t.Fatal(req.URL.Path)
					}
					return &http.Response{StatusCode: code, Body: io.NopCloser(strings.NewReader(body))}, nil
				})}
				conn := &connection{console: xhome.Console{ID: "console", Power: "On"}, service: client,
					restart: func(context.Context) error { t.Fatal("automatic restart"); return nil },
					startManagement: func(ctx context.Context) error {
						starts++
						if ctx.Err() != nil || closed != 1 || checks != 1 || b.State().Status != Recovering {
							t.Fatal("unsafe recovery")
						}
						if tc.name == "unsupported" {
							return xal.ErrPowerRejected
						}
						if tc.name == "management reports off" {
							return xal.ErrConsoleNotOn
						}
						switch tc.name {
						case "command 401", "command 403", "state 401":
							code := 401
							if tc.name == "command 403" {
								code = 403
							}
							return &xal.PowerError{Stage: strings.Fields(tc.name)[0], Err: &transport.StatusError{Code: code}}
						}
						return nil
					},
				}
				sess, err := b.prepareStream(ctx, conn)
				if (err == nil) != tc.ready || (sess != nil) != tc.ready || plays != tc.plays || starts != tc.starts {
					t.Fatal(err, plays, starts)
				}
				if !tc.ready && (!errors.Is(err, xhome.ErrStreamingServiceTimeout) || !errors.Is(err, errStreamUnavailable)) {
					t.Fatal(err)
				}
			})
		})
	}
}
