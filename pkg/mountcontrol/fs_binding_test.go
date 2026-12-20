package mountcontrol

import "testing"

func TestFSBindingUpdateValidation(t *testing.T) {
	for _, tc := range []struct {
		name      string
		update    FSBindingUpdate
		wantError bool
	}{
		{"bind", FSBindingUpdate{Path: "/.deps", FSID: "A"}, false},
		{"unbind", FSBindingUpdate{Path: "/.deps", ExpectedFSID: "A"}, false},
		{"bind unexpectedly competing", FSBindingUpdate{Path: "/.deps", FSID: "A", ExpectedFSID: "B"}, true},
		{"unbind without expectation", FSBindingUpdate{Path: "/.deps"}, true},
		{"root", FSBindingUpdate{Path: "/", FSID: "A"}, true},
		{"non-canonical", FSBindingUpdate{Path: "/.deps/", FSID: "A"}, true},
		{"empty fs id and expectation", FSBindingUpdate{Path: "/.deps", FSID: ""}, true},
		{"whitespace fs id", FSBindingUpdate{Path: "/.deps", FSID: " A"}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := validateFSBindingUpdate(&tc.update)
			if (err != nil) != tc.wantError {
				t.Fatalf("validate(%+v) = %v, wantError=%v", tc.update, err, tc.wantError)
			}
		})
	}
}
