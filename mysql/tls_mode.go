// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package mysql

// TLSMode says whether a connection uses TLS.
type TLSMode int

const (
	// TLSPreferred uses TLS when the server offers it, without verifying the
	// server's certificate, and plain TCP when it does not. It is what the
	// MySQL clients default to, and what an unset mode means.
	TLSPreferred TLSMode = iota
	// TLSDisabled never uses TLS.
	TLSDisabled
	// TLSRequired refuses a server without TLS, and does not verify its
	// certificate.
	TLSRequired
	// TLSVerifyCA refuses a server without TLS or whose certificate does not
	// chain to a trusted root.
	TLSVerifyCA
	// TLSVerifyFull also checks the certificate names the host.
	TLSVerifyFull
)

func (m TLSMode) wanted() bool { return m != TLSDisabled }

func (m TLSMode) required() bool { return m >= TLSRequired }

func (m TLSMode) verifies() bool { return m >= TLSVerifyCA }
