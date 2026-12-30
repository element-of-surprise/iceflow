// Package netaddr checks configured listener and advertised addresses without resolving or rewriting them.
package netaddr

import (
	"net"
	"net/netip"
	"regexp"
	"strconv"
	"strings"

	"github.com/element-of-surprise/iceflow/service/errors"
)

// hostLabel accepts a DNS label, including underscores but not leading or trailing hyphens.
var hostLabel = regexp.MustCompile(`^[A-Za-z0-9_]([A-Za-z0-9_-]{0,61}[A-Za-z0-9_])?$`)

// zoneID accepts the unreserved characters in a scoped IPv6 address.
var zoneID = regexp.MustCompile(`^[A-Za-z0-9._~-]+$`)

// Listener checks host:port syntax, permitting an empty or wildcard host and port zero for binding.
func Listener(s string) error {
	_, _, err := splitAddress(s)
	return err
}

// Endpoint checks an advertised host:port, refusing a missing or wildcard host or a zero port.
// It neither resolves the route nor proves that its owner controls it.
func Endpoint(s string) error {
	host, port, err := splitAddress(s)
	switch {
	case err != nil:
		return err
	case host == "":
		return errors.New("host is empty")
	case port == 0:
		return errors.New("port is 0")
	}
	if addr, err := netip.ParseAddr(host); err == nil && addr.WithZone("").Unmap().IsUnspecified() {
		return errors.New("host is a wildcard address")
	}
	return nil
}

// splitAddress parses the exact host:port spelling without removing IPv6 brackets from the caller's address.
func splitAddress(s string) (string, uint64, error) {
	host, port, err := net.SplitHostPort(s)
	if err != nil {
		return "", 0, err
	}
	if net.JoinHostPort(host, port) != s {
		return "", 0, errors.New("brackets enclose a host that is not an IPv6 address")
	}
	if host != "" {
		if err := checkHost(host); err != nil {
			return "", 0, err
		}
	}
	n, err := strconv.ParseUint(port, 10, 16)
	if err != nil {
		return "", 0, errors.New("port is not a decimal number from 0 to 65535")
	}
	return host, n, nil
}

// checkHost accepts an IP address with an optional unreserved zone or a dotted DNS name with valid labels.
func checkHost(host string) error {
	if addr, err := netip.ParseAddr(host); err == nil {
		if zone := addr.Zone(); zone != "" && !zoneID.MatchString(zone) {
			return errors.New("host has an IPv6 zone with a character that is not unreserved")
		}
		return nil
	}
	name := strings.TrimSuffix(host, ".")
	if len(name) > 253 || strings.Trim(name, "0123456789.") == "" {
		return errors.New("host is neither an IP address nor a host name")
	}
	for label := range strings.SplitSeq(name, ".") {
		if !hostLabel.MatchString(label) {
			return errors.New("host is neither an IP address nor a host name")
		}
	}
	return nil
}
