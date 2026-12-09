package mountcontrol

import "testing"

func TestBindingRefreshEndpoint(t *testing.T) {
	for _, tt := range []struct {
		a, b  string
		equal bool
	}{
		{"https://drive9.example", "https://DRIVE9.Example:443/", true},
		{"http://drive9.example/deploy", "http://DRIVE9.Example:80/deploy/", true},
		{"https://drive9.example:8443/deploy", "https://DRIVE9.Example:8443/deploy", true},
		{"https://[fe80::a%25En0]/deploy", "https://[FE80::A%25En0]:443/deploy", true},
		{"https://drive9.example", "http://drive9.example:80", false},
		{"https://drive9.example", "https://drive9.example:8443", false},
		{"https://drive9.example", "https://drive9.example:80", false},
		{"https://drive9.example/deploy", "https://drive9.example:443/Deploy", false},
		{"https://drive9.example/deploy", "https://drive9.example:443", false},
		{"https://drive9.example/a%2Fb", "https://drive9.example:443/a/b", false},
		{"https://[fe80::a%25En0]", "https://[fe80::a%25en0]:443", false},
	} {
		if got := BindingRefreshEndpoint(tt.a) == BindingRefreshEndpoint(tt.b); got != tt.equal {
			t.Errorf("BindingRefreshEndpoint equality for %q and %q = %t, want %t", tt.a, tt.b, got, tt.equal)
		}
	}
}
