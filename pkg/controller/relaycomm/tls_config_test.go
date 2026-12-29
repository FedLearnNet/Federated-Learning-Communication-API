package relaycomm

import "testing"

func TestClientTLSConfigRefusesUnverifiedInProd(t *testing.T) {
	if _, err := ClientTLSConfig("prod", "self-signed"); err == nil {
		t.Fatal("prod accepted a self-signed relay")
	}
	if cfg, err := ClientTLSConfig("dev", ""); err != nil || !cfg.InsecureSkipVerify {
		t.Fatalf("dev default: %v %v", cfg, err)
	}
	if cfg, err := ClientTLSConfig("dev", "off"); err != nil || cfg != nil {
		t.Fatalf("off: %v %v", cfg, err)
	}
}
