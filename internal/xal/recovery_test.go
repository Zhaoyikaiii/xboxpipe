package xal

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"testing"
	"testing/synctest"
	"time"
)

func TestStreamRecoveryCommand(t *testing.T) {
	for _, tc := range []struct {
		name         string
		wantCommands int
		want         error
	}{
		{"start management", 1, nil}, {"off", 0, ErrConsoleNotOn}, {"disabled", 0, ErrRemoteDisabled},
		{"wrong device", 0, errConsoleMissing}, {"restart", 1, nil}, {"stale power", 1, nil},
		{"rejected", 1, ErrPowerRejected}, {"unconfirmed", 1, ErrPowerUnknown},
		{"stays off", 1, context.DeadlineExceeded}, {"cancel", 1, context.Canceled},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				start := time.Now()
				commands := 0
				r := ConsoleReader{http: &http.Client{Transport: roundTrip(func(req *http.Request) (*http.Response, error) {
					switch req.Method + " " + req.URL.Path {
					case "GET /lists/devices":
						id, power := "one", "On"
						elapsed := time.Since(start)
						switch tc.name {
						case "wrong device":
							id = "two"
						case "off":
							power = "ConnectedStandby"
						case "restart":
							if elapsed >= 15*time.Second && elapsed < 45*time.Second {
								power = "Off"
							}
						case "stays off":
							if commands > 0 {
								power = "Off"
							}
						case "cancel":
							if commands > 0 {
								cancel()
							}
						}
						return jsonResp(200, fmt.Sprintf(`{"status":{"errorCode":"OK"},"result":[{"id":%q,"powerState":%q,"remoteManagementEnabled":true,"consoleStreamingEnabled":%t}]}`, id, power, tc.name != "disabled")), nil
					case "POST /commands":
						commands++
						var data struct {
							Type, Command, LinkedXboxID string
							Parameters                  []object
						}
						if err := json.NewDecoder(req.Body).Decode(&data); err != nil {
							t.Fatal(err)
						}
						kind, cmd := "Power", "Reboot"
						if tc.name == "start management" {
							kind, cmd = "GameStreaming", "StartStreamingManagementService"
						}
						if commands > tc.wantCommands || data.Type != kind || data.Command != cmd || data.LinkedXboxID != "one" || len(data.Parameters) != 1 || len(data.Parameters[0]) != 0 {
							t.Fatal("wrong or repeated command", data)
						}
						return jsonResp(200, `{"status":{"errorCode":"OK"},"opId":"a"}`), nil
					case "GET /opStatus":
						if req.Header.Get("x-xbl-opId") != "a" || req.Header.Get("x-xbl-deviceId") != "one" {
							t.Fatal("wrong operation")
						}
						state := "Succeeded"
						if tc.name == "rejected" {
							state = "Error"
						}
						if tc.name == "unconfirmed" {
							state = "TimedOut"
						}
						return jsonResp(200, fmt.Sprintf(`{"status":{"errorCode":"OK"},"opStatusList":[{"opId":"a","operationStatus":%q}]}`, state)), nil
					default:
						t.Fatal("unexpected request")
						return nil, nil
					}
				})}}
				f := r.Restart
				if tc.name == "start management" {
					f = r.StartStreamingManagement
				}
				err := f(ctx, "one")
				if !errors.Is(err, tc.want) || commands != tc.wantCommands {
					t.Fatal(err, commands)
				}
				elapsed := time.Since(start)
				if tc.name == "restart" && elapsed != 55*time.Second || tc.name == "stale power" && elapsed != time.Minute {
					t.Fatal("incorrect boot grace period", elapsed)
				}
			})
		})
	}
}
