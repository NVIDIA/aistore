// Package cmn provides common types and utilities for AIStore.
/*
 * Copyright (c) 2026, NVIDIA CORPORATION. All rights reserved.
 */
package cmn

import (
	"testing"
	"time"

	"github.com/NVIDIA/aistore/cmn/cos"
)

// transport.rx_timeout: zero derives at use, explicit values must cover a healthy idle request
func TestTransportRxTimeout(t *testing.T) {
	tests := []struct {
		name     string
		rx       time.Duration
		sendFile time.Duration
		wantErr  bool
		want     time.Duration
	}{
		{name: "derived: send_file_time", sendFile: 5 * time.Minute, want: 7*time.Minute + 30*time.Second}, // 1.5*5m
		{name: "derived: idle term", sendFile: time.Second, want: 15 * time.Second},                        // 1.5*(2*4s + 2s)
		{name: "negative", rx: -time.Second, wantErr: true},
		{name: "too small", rx: 15 * time.Second, wantErr: true}, // 2/3*15s == 2*4s + 2s
		{name: "smallest", rx: 16 * time.Second, sendFile: time.Minute, want: 16 * time.Second},
		{name: "effectively off", rx: time.Hour, sendFile: time.Minute, want: time.Hour},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := TransportConf{RxTimeout: cos.Duration(test.rx)} // default idle_teardown (4s)
			err := c.Validate()
			if test.wantErr {
				if err == nil {
					t.Fatalf("expected error for rx_timeout %v", test.rx)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if c.RxTimeout.D() != test.rx {
				t.Fatalf("validate changed rx_timeout: %v", c.RxTimeout)
			}
			if got := c.rxTimeout(test.sendFile); got != test.want {
				t.Fatalf("rx timeout %v, want %v", got, test.want)
			}
		})
	}
}
