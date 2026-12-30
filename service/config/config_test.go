package config

import (
	"bytes"
	"cmp"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"math"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"syscall"
	"testing"
	"time"

	pb "github.com/element-of-surprise/iceflow/proto"
	configpb "github.com/element-of-surprise/iceflow/proto/config"
	storagepb "github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/auth/entra"
	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/cluster"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/engine"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/integrity"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/element-of-surprise/iceflow/service/query"
	"github.com/element-of-surprise/iceflow/service/query/compile"
	"github.com/element-of-surprise/iceflow/service/transaction"
	"github.com/gostdlib/base/values/immutable"
	"github.com/gostdlib/base/values/isset"
	"github.com/gostdlib/base/values/sizes"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/structpb"
)

func TestResolveOptions(t *testing.T) {
	t.Parallel()
	// child extends the root it receives, so its result shows which value the previous option returned.
	child := func(o options) (options, error) {
		o.temporaryRoot += "/child"
		return o, nil
	}
	tests := []struct {
		name    string
		opts    []Option
		want    string
		wantErr bool
	}{
		{name: "Success: no options override nothing"},
		{name: "Success: an absolute root is kept", opts: []Option{WithTemporaryRoot("/var/lib/iceflow")}, want: "/var/lib/iceflow"},
		{name: "Success: a legal root is kept exactly, without trimming or cleaning", opts: []Option{WithTemporaryRoot(" scratch/../tmp/ ")}, want: " scratch/../tmp/ "},
		{name: "Success: the last override wins", opts: []Option{WithTemporaryRoot("/first"), WithTemporaryRoot("/second")}, want: "/second"},
		{name: "Success: each option receives the previous option's result", opts: []Option{WithTemporaryRoot("/first"), child}, want: "/first/child"},
		{name: "Error: a nil option", opts: []Option{nil}, wantErr: true},
		{name: "Error: an empty root", opts: []Option{WithTemporaryRoot("")}, wantErr: true},
		{name: "Error: a root with invalid UTF-8", opts: []Option{WithTemporaryRoot("/var/lib/\xff")}, wantErr: true},
		{name: "Error: a root with a NUL byte", opts: []Option{WithTemporaryRoot("/var/lib/\x00iceflow")}, wantErr: true},
		{name: "Error: an invalid override after a valid one", opts: []Option{WithTemporaryRoot("/first"), WithTemporaryRoot("")}, wantErr: true},
	}
	for _, test := range tests {
		got, err := resolveOptions(test.opts)
		if (err != nil) != test.wantErr {
			t.Errorf("TestResolveOptions(%s): got err == %v, wantErr == %t", test.name, err, test.wantErr)
			continue
		}
		if err == nil && got.temporaryRoot != test.want {
			t.Errorf("TestResolveOptions(%s): got temporary root %q, want %q", test.name, got.temporaryRoot, test.want)
		}
	}
}

func TestLoad(t *testing.T) {
	t.Parallel()
	wd, err := os.Getwd()
	if err != nil {
		t.Fatalf("TestLoad: %v", err)
	}
	// override is where Load resolves the relative temporary root override in these rows. Nothing may create it.
	override := wd + string(filepath.Separator) + "iceflow-load-test-override"
	marshal := func(m proto.Message) []byte {
		data, err := proto.Marshal(m)
		if err != nil {
			t.Fatalf("TestLoad: %v", err)
		}
		return data
	}
	// version appends format_version 1 to an encoded record. Decoding keeps the last value of a repeated field.
	version := func(data []byte) []byte {
		return protowire.AppendVarint(protowire.AppendTag(data, 1, protowire.VarintType), 1)
	}
	const joiner = "9b2f7c1e-4a3d-4f5e-8c6b-1d2e3f4a5b6c"

	// rel names the manifest of a bundle in relBase relative to the working directory, without changing it. Rel is
	// lexical, so it starts from the working directory's physical path, whose parents the .. steps reach.
	relBase := t.TempDir()
	physical, err := filepath.EvalSymlinks(wd)
	if err != nil {
		t.Fatalf("TestLoad: %v", err)
	}
	relManifest := filepath.Join(relBase, "deploy", "manifest.pb")
	// No relative path leads to another Windows volume, so only the row needing one is skipped when both paths name
	// different volumes. Every other failure stays fatal.
	var rel, relSkip string
	if v, w := filepath.VolumeName(relManifest), filepath.VolumeName(physical); v != "" && w != "" && !strings.EqualFold(v, w) {
		relSkip = fmt.Sprintf("no relative path leads from the working directory's volume %s to the temporary directory's volume %s", w, v)
	} else if rel, err = filepath.Rel(physical, relManifest); err != nil {
		t.Fatalf("TestLoad: %v", err)
	}
	// relOrigin is the manifest directory as Load names it: rel's directory, as written, in the working directory.
	relDir, _ := filepath.Split(rel)
	relOrigin := wd + string(filepath.Separator) + relDir

	tests := []struct {
		name     string
		records  func(*bundle) // changes the valid records before they are encoded
		files    func(*bundle) // changes the encoded components and the manifest record before it is encoded
		base     string        // holds the bundle instead of a new temporary directory
		manifest string        // replaces manifest.pb as the path, relative to the bundle directory, given to Load
		path     string        // replaces the whole manifest path given to Load
		skip     string        // why this environment cannot represent the row, which then does not run
		opts     []Option
		done     error         // ends Load's context with context.Canceled or context.DeadlineExceeded
		want     func(*Config) // changes the configuration expected from the valid bundle
		errType  errors.Type   // the type of a wanted error that is not a permanent invalid argument
		wantErr  bool
	}{
		{name: "Success: every component is decoded, converted and resolved against its own directory"},
		{
			// Only the spelling of the manifest directory changes; absolute references and every value are unchanged.
			name: "Success: a relative manifest path resolves against the working directory and components against theirs",
			base: relBase,
			path: rel,
			skip: relSkip,
			want: func(c *Config) {
				c.CertificateFile, c.ClientCAFile = relOrigin+"security/tls/server.crt", relOrigin+"security/tls/ca.pem"
				c.TemporaryRoot = relOrigin + "node/../scratch"
				c.TrustRoots = immutable.NewSlice([]string{relOrigin + "security/roots/a.pem", c.TrustRoots.Get(1)})
			},
		},
		{
			name: "Success: the last temporary root override wins and resolves against the working directory",
			opts: []Option{WithTemporaryRoot(filepath.Join(wd, "ignored")), WithTemporaryRoot("iceflow-load-test-override")},
			want: func(c *Config) { c.TemporaryRoot = override },
		},
		{
			name:    "Success: an override replaces an empty configured temporary root before validation",
			records: func(b *bundle) { b.node.GetNode().TemporaryRoot = "" },
			opts:    []Option{WithTemporaryRoot("iceflow-load-test-override")},
			want:    func(c *Config) { c.TemporaryRoot = override },
		},
		{
			name:    "Success: a joining local member need not be a bootstrap member",
			records: func(b *bundle) { b.node.GetNode().Local = wireMember("node-d", joiner, 4) },
			want:    func(c *Config) { c.Local = nativeMember("node-d", joiner, 4) },
		},
		{
			name: "Success: the default credential chain without a client ID",
			records: func(b *bundle) {
				b.node.GetNode().CredentialMode = configpb.CredentialMode_CREDENTIAL_MODE_DEFAULT_CHAIN
				b.node.GetNode().ManagedIdentityClientId = ""
			},
			want: func(c *Config) { c.CredentialMode, c.ManagedIdentityClientID = blob.CredentialDefaultChain, "" },
		},
		{
			name: "Success: no client CA and no recovery trust roots",
			records: func(b *bundle) {
				b.security.GetSecurity().ClientCaFile, b.security.GetSecurity().RecoveryTrustRoots = "", nil
			},
			want: func(c *Config) { c.ClientCAFile, c.TrustRoots = "", immutable.NewSlice([]string{}) },
		},
		{
			name: "Success: a v1.0 issuer with an explicit discovery URL and two audiences that share it",
			records: func(b *bundle) {
				is := b.security.GetSecurity().Issuers[0]
				is.Url = "https://sts.windows.net/" + is.TenantId + "/"
				is.DiscoveryUrl = "https://login.microsoftonline.com/" + is.TenantId + "/.well-known/openid-configuration"
				other := is.CloneVT()
				other.Audience = "api://iceflow-admin"
				b.security.GetSecurity().Issuers = append(b.security.GetSecurity().Issuers, other)
			},
			want: func(c *Config) {
				is := c.Issuers.Get(0)
				is.URL = "https://sts.windows.net/" + is.TenantID + "/"
				is.DiscoveryURL = "https://login.microsoftonline.com/" + is.TenantID + "/.well-known/openid-configuration"
				other := is
				other.Audience = "api://iceflow-admin"
				c.Issuers = immutable.NewSlice([]entra.Issuer{is, other})
			},
		},
		{
			name:    "Success: a present zero disk-cache budget disables the disk tier",
			records: func(b *bundle) { b.resources.GetResources().Cache.DiskBytes = proto.Int64(0) },
			want:    func(c *Config) { c.Cache.DiskBytes = 0 },
		},
		{
			name: "Success: a present zero server time error and rate error are declared bounds, not missing ones",
			records: func(b *bundle) {
				c := b.resources.GetResources().Clock
				c.ServerTimeError, c.MaxRateErrorPpm = &durationpb.Duration{}, proto.Uint32(0)
			},
			want: func(c *Config) {
				c.Clock.ServerTimeError, c.Clock.MaxRateErrorPPM = isset.Int64{}.Set(0), isset.Uint32{}.Set(0)
			},
		},
		{
			// Twice the error plus the one-second Date quantum is 1ns below twice the 604s expiry uncertainty.
			name: "Success: the largest server time error that leaves room for a Date quantum",
			records: func(b *bundle) {
				b.resources.GetResources().Clock.ServerTimeError = &durationpb.Duration{Seconds: 603, Nanos: 499_999_999}
			},
			want: func(c *Config) {
				c.Clock.ServerTimeError = isset.Int64{}.Set(int64(603*time.Second + 499_999_999))
			},
		},
		{
			name:    "Success: the largest rate error below one million parts per million",
			records: func(b *bundle) { b.resources.GetResources().Clock.MaxRateErrorPpm = proto.Uint32(999_999) },
			want:    func(c *Config) { c.Clock.MaxRateErrorPPM = isset.Uint32{}.Set(999_999) },
		},
		{
			// The version follows the body, which proto.Marshal never produces, so the digest is of these bytes alone.
			name: "Success: a valid noncanonical encoding is hashed as the bytes read",
			files: func(b *bundle) {
				b.put(resourcesPath, version(marshal(&configpb.ConfigurationRecord{Body: b.resources.Body})))
			},
		},
		{
			name:  "Success: a component reached through a symbolic link that stays in the manifest directory",
			files: func(b *bundle) { b.link(b.manifest.GetManifest().GetResources(), "limits.pb") },
		},
		{
			name: "Success: listeners and advertised endpoints keep each supported host form as written",
			records: func(b *bundle) {
				n := b.node.GetNode()
				n.PublicListener, n.AdminListener = "[::]:8443", "[fe80::1%eth0]:9443"
				n.Local.Endpoint, n.Local.RaftEndpoint = "192.0.2.1:7443", "[2001:db8::a]:7444"
				n.BootstrapMembers[1].Endpoint, n.BootstrapMembers[1].RaftEndpoint = "Node_B.example.:7443", "[fe80::b%en0]:7444"
			},
			want: func(c *Config) {
				c.PublicEndpoint, c.AdminEndpoint = "[::]:8443", "[fe80::1%eth0]:9443"
				c.Local.Owner.Endpoint, c.Local.RaftEndpoint = "192.0.2.1:7443", "[2001:db8::a]:7444"
				members := c.Members.Copy()
				members[1].Owner.Endpoint, members[1].RaftEndpoint = "Node_B.example.:7443", "[fe80::b%en0]:7444"
				c.Members = immutable.NewSlice(members)
			},
		},
		{name: "Error: a nil option", opts: []Option{nil}, wantErr: true},
		{name: "Error: an empty temporary root override", opts: []Option{WithTemporaryRoot("")}, wantErr: true},
		{name: "Error: a manifest path with a NUL byte", manifest: "manifest.pb\x00", wantErr: true},
		{name: "Error: a manifest path that names a directory", manifest: "node", wantErr: true},
		{
			// The appended field decodes to the same record, so only the digest of the bytes read can reject it.
			name:    "Error: a component that does not match its manifest digest",
			files:   func(b *bundle) { b.files[nodePath] = version(b.files[nodePath]) },
			wantErr: true,
		},
		{
			name: "Error: an uppercase manifest digest",
			files: func(b *bundle) {
				ref := b.manifest.GetManifest().GetNode()
				ref.Sha256 = strings.ToUpper(ref.Sha256)
			},
			wantErr: true,
		},
		{name: "Error: an unsupported component format version", records: func(b *bundle) { b.security.FormatVersion = 2 }, wantErr: true},
		{name: "Error: a component holding another component's body", records: func(b *bundle) { b.node = b.resources }, wantErr: true},
		{name: "Error: a manifest file holding a component", records: func(b *bundle) { b.manifest = b.node }, wantErr: true},
		{name: "Error: a missing component reference", records: func(b *bundle) { b.manifest.GetManifest().Resources = nil }, wantErr: true},
		{name: "Error: two references to one file", records: func(b *bundle) { b.manifest.GetManifest().Security.Path = nodePath }, wantErr: true},
		{
			name: "Error: an absolute component reference to an existing file",
			records: func(b *bundle) {
				ref := b.manifest.GetManifest().GetNode()
				ref.Path = filepath.Join(b.dir, ref.Path)
			},
			wantErr: true,
		},
		{name: "Error: a component reference that escapes through ..", records: func(b *bundle) { b.manifest.GetManifest().GetNode().Path = "../node.pb" }, wantErr: true},
		{
			name: "Error: a symbolic link that escapes the manifest directory",
			files: func(b *bundle) {
				ref := b.manifest.GetManifest().GetResources()
				b.move(ref, "../resources.pb")
				b.link(ref, "limits.pb")
			},
			wantErr: true,
		},
		{
			name: "Error: a symbolic link loop",
			files: func(b *bundle) {
				b.links["loop.pb"] = "loop.pb"
				b.manifest.GetManifest().GetResources().Path = "loop.pb"
			},
			wantErr: true,
		},
		{name: "Error: a component reference with a NUL byte", files: func(b *bundle) { b.manifest.GetManifest().GetResources().Path = "resources.pb\x00" }, wantErr: true},
		{
			name: "Error: an unknown field",
			records: func(b *bundle) {
				b.security.GetSecurity().ProtoReflect().SetUnknown(protowire.AppendVarint(protowire.AppendTag(nil, 99, protowire.VarintType), 1))
			},
			wantErr: true,
		},
		{name: "Error: an unknown enum number", records: func(b *bundle) { b.node.GetNode().CredentialMode = 99 }, wantErr: true},
		{name: "Error: a missing resource group", records: func(b *bundle) { b.resources.GetResources().Engine = nil }, wantErr: true},
		{name: "Error: an absent disk-cache budget, unlike a present zero", records: func(b *bundle) { b.resources.GetResources().Cache.DiskBytes = nil }, wantErr: true},
		{name: "Error: an omitted cache entry count, which has no default", records: func(b *bundle) { b.resources.GetResources().Cache.Entries = 0 }, wantErr: true},
		{name: "Error: a missing duration", records: func(b *bundle) { b.resources.GetResources().Cursors.Idle = nil }, wantErr: true},
		{name: "Error: an omitted lease-acquisition limit, which has no default", records: func(b *bundle) { b.resources.GetResources().Lifetimes.LeaseAcquisitions = 0 }, wantErr: true},
		{name: "Error: a count larger than the largest int", records: func(b *bundle) { b.resources.GetResources().QueryConcurrency = math.MaxUint64 }, wantErr: true},
		{name: "Error: cursor rows exceed the largest wire page", records: func(b *bundle) { b.resources.GetResources().Cursors.Rows = math.MaxUint32 + 1 }, wantErr: true},
		{name: "Error: a duration beyond the time.Duration range", records: func(b *bundle) { b.resources.GetResources().FetchTimeout = &durationpb.Duration{Seconds: 9223372037} }, wantErr: true},
		{name: "Error: a spill ceiling above usable temporary storage", records: func(b *bundle) { b.resources.GetResources().Engine.SpillBytes = math.MaxInt64 }, wantErr: true},
		{name: "Error: a missing clock declaration", records: func(b *bundle) { b.resources.GetResources().Clock = nil }, wantErr: true},
		{name: "Error: an absent server time error, unlike a present zero", records: func(b *bundle) { b.resources.GetResources().Clock.ServerTimeError = nil }, wantErr: true},
		{name: "Error: an absent rate error, unlike a present zero", records: func(b *bundle) { b.resources.GetResources().Clock.MaxRateErrorPpm = nil }, wantErr: true},
		{name: "Error: an absent sample age", records: func(b *bundle) { b.resources.GetResources().Clock.MaxSampleAge = nil }, wantErr: true},
		{name: "Error: a zero sample age", records: func(b *bundle) { b.resources.GetResources().Clock.MaxSampleAge = &durationpb.Duration{} }, wantErr: true},
		{name: "Error: an unasserted host suspension bound", records: func(b *bundle) { b.resources.GetResources().Clock.HostSuspensionDisabled = false }, wantErr: true},
		{
			name:    "Error: a negative server time error",
			records: func(b *bundle) { b.resources.GetResources().Clock.ServerTimeError = &durationpb.Duration{Seconds: -1} }, wantErr: true,
		},
		{
			name: "Error: a server time error beyond the time.Duration range",
			records: func(b *bundle) {
				b.resources.GetResources().Clock.ServerTimeError = &durationpb.Duration{Seconds: 9223372037}
			}, wantErr: true,
		},
		{
			// Twice the error plus the one-second Date quantum is exactly twice the 604s expiry uncertainty.
			name: "Error: a server time error that leaves no room for a Date quantum",
			records: func(b *bundle) {
				b.resources.GetResources().Clock.ServerTimeError = &durationpb.Duration{Seconds: 603, Nanos: 500_000_000}
			}, wantErr: true,
		},
		{
			// Only the expiry uncertainty changes, so the policy's radius must come from it.
			name: "Error: a server time error larger than the expiry uncertainty",
			records: func(b *bundle) {
				b.resources.GetResources().Lifetimes.ExpiryUncertainty = &durationpb.Duration{Seconds: 1}
			}, wantErr: true,
		},
		{name: "Error: a rate error of one million parts per million", records: func(b *bundle) { b.resources.GetResources().Clock.MaxRateErrorPpm = proto.Uint32(1_000_000) }, wantErr: true},
		{name: "Error: an account URL with a query", records: func(b *bundle) { b.node.GetNode().AccountUrl += "/?sig=secret" }, wantErr: true},
		{name: "Error: an http account URL", records: func(b *bundle) { b.node.GetNode().AccountUrl = "http://example.blob.core.windows.net" }, wantErr: true},
		{name: "Error: a container name with an uppercase letter", records: func(b *bundle) { b.node.GetNode().Container = "Warehouse" }, wantErr: true},
		{name: "Error: a prefix with a trailing slash", records: func(b *bundle) { b.node.GetNode().Prefix = "iceflow/" }, wantErr: true},
		{name: "Error: an account URL with a path", records: func(b *bundle) { b.node.GetNode().AccountUrl += "/warehouse" }, wantErr: true},
		{name: "Error: a prefix that climbs out of its tenant", records: func(b *bundle) { b.node.GetNode().Prefix = "tenant/../other" }, wantErr: true},
		{name: "Error: a prefix with a backslash", records: func(b *bundle) { b.node.GetNode().Prefix = `iceflow\prod` }, wantErr: true},
		{name: "Error: a prefix with a control character", records: func(b *bundle) { b.node.GetNode().Prefix = "iceflow\x7fprod" }, wantErr: true},
		{name: "Error: a prefix segment ending with a dot", records: func(b *bundle) { b.node.GetNode().Prefix = "iceflow./prod" }, wantErr: true},
		{
			name:    "Error: a prefix of 1023 characters leaves no room for a blob name",
			records: func(b *bundle) { b.node.GetNode().Prefix = strings.Repeat("é", 1023) }, wantErr: true,
		},
		{
			name:    "Error: a prefix of 254 segments leaves no room for a blob name",
			records: func(b *bundle) { b.node.GetNode().Prefix = strings.Repeat("a/", 253) + "a" }, wantErr: true,
		},
		{
			name:    "Success: a prefix of 1022 two-byte characters leaves room for a one-character blob name",
			records: func(b *bundle) { b.node.GetNode().Prefix = strings.Repeat("é", 1022) },
			want:    func(c *Config) { c.Prefix = strings.Repeat("é", 1022) },
		},
		{
			name:    "Success: a prefix of 253 segments leaves room for a one-segment blob name",
			records: func(b *bundle) { b.node.GetNode().Prefix = strings.Repeat("a/", 252) + "a" },
			want:    func(c *Config) { c.Prefix = strings.Repeat("a/", 252) + "a" },
		},
		{name: "Error: a listener without a port", records: func(b *bundle) { b.node.GetNode().PublicListener = "localhost" }, wantErr: true},
		{name: "Error: a public listener host with a space", records: func(b *bundle) { b.node.GetNode().PublicListener = "local host:8443" }, wantErr: true},
		{name: "Error: an admin listener IPv6 zone with a control character", records: func(b *bundle) { b.node.GetNode().AdminListener = "[fe80::1%eth0\n]:9443" }, wantErr: true},
		{
			name: "Error: the default credential chain with a client ID",
			records: func(b *bundle) {
				b.node.GetNode().CredentialMode = configpb.CredentialMode_CREDENTIAL_MODE_DEFAULT_CHAIN
			},
			wantErr: true,
		},
		{
			name: "Error: an unspecified credential mode",
			records: func(b *bundle) {
				b.node.GetNode().CredentialMode = configpb.CredentialMode_CREDENTIAL_MODE_UNSPECIFIED
			},
			wantErr: true,
		},
		{name: "Error: an empty temporary root without an override", records: func(b *bundle) { b.node.GetNode().TemporaryRoot = "" }, wantErr: true},
		{name: "Error: a missing local member", records: func(b *bundle) { b.node.GetNode().Local = nil }, wantErr: true},
		{name: "Error: no bootstrap members", records: func(b *bundle) { b.node.GetNode().BootstrapMembers = nil }, wantErr: true},
		{name: "Error: a repeated bootstrap node ID", records: func(b *bundle) { b.node.GetNode().BootstrapMembers[1].NodeId = "node-a" }, wantErr: true},
		{
			name: "Error: an uppercase process incarnation",
			records: func(b *bundle) {
				local := b.node.GetNode().Local
				local.ProcessIncarnation = strings.ToUpper(local.ProcessIncarnation)
			},
			wantErr: true,
		},
		{name: "Error: a zero replica ID", records: func(b *bundle) { b.node.GetNode().BootstrapMembers[2].ReplicaId = 0 }, wantErr: true},
		{name: "Error: an advertised wildcard endpoint", records: func(b *bundle) { b.node.GetNode().Local.Endpoint = "[::]:7443" }, wantErr: true},
		{name: "Error: an advertised zero Raft port", records: func(b *bundle) { b.node.GetNode().BootstrapMembers[0].RaftEndpoint = "node-a.example:0" }, wantErr: true},
		{name: "Error: an advertised owner endpoint host with a NUL byte", records: func(b *bundle) { b.node.GetNode().Local.Endpoint = "node\x00.example:7443" }, wantErr: true},
		{name: "Error: an advertised Raft endpoint host with a path", records: func(b *bundle) { b.node.GetNode().BootstrapMembers[1].RaftEndpoint = "node-b.example/raft:7444" }, wantErr: true},
		{name: "Error: a missing certificate file", records: func(b *bundle) { b.security.GetSecurity().CertificateFile = "" }, wantErr: true},
		{name: "Error: no issuers", records: func(b *bundle) { b.security.GetSecurity().Issuers = nil }, wantErr: true},
		{name: "Error: an issuer URL that is not HTTPS", records: func(b *bundle) {
			is := b.security.GetSecurity().Issuers[0]
			is.Url = strings.Replace(is.Url, "https://", "http://", 1)
		}, wantErr: true},
		{name: "Error: a discovery URL with a query", records: func(b *bundle) {
			is := b.security.GetSecurity().Issuers[0]
			is.DiscoveryUrl = is.Url + "/.well-known/openid-configuration?appid=1"
		}, wantErr: true},
		{
			name: "Error: an exactly repeated issuer acceptance",
			records: func(b *bundle) {
				s := b.security.GetSecurity()
				s.Issuers = append(s.Issuers, s.Issuers[0].CloneVT())
			},
			wantErr: true,
		},
		{
			name: "Error: two audiences of one issuer with conflicting discovery URLs",
			records: func(b *bundle) {
				s := b.security.GetSecurity()
				other := s.Issuers[0].CloneVT()
				other.Audience, other.DiscoveryUrl = "api://iceflow-admin", other.Url+"/.well-known/openid-configuration"
				s.Issuers = append(s.Issuers, other)
			},
			wantErr: true,
		},
		{
			name: "Error: a repeated administrator",
			records: func(b *bundle) {
				s := b.security.GetSecurity()
				s.Administrators = append(s.Administrators, &pb.Principal{Provider: "github", TenantId: "element-of-surprise", SubjectId: "octocat"})
			},
			wantErr: true,
		},
		{name: "Error: an Entra administrator without UUID identities", records: func(b *bundle) { b.security.GetSecurity().Administrators[0].SubjectId = "octocat" }, wantErr: true},
		{
			name: "Error: a repeated recovery trust root",
			records: func(b *bundle) {
				s := b.security.GetSecurity()
				s.RecoveryTrustRoots = append(s.RecoveryTrustRoots, s.RecoveryTrustRoots[0])
			},
			wantErr: true,
		},
		{name: "Error: a canceled context", done: context.Canceled, errType: errors.TypeCanceled, wantErr: true},
		{name: "Error: an expired deadline", done: context.DeadlineExceeded, errType: errors.TypeDeadlineExceeded, wantErr: true},
		{name: "Error: a missing manifest", manifest: "missing.pb", errType: errors.TypeNotFound, wantErr: true},
		{name: "Error: a missing component file", files: func(b *bundle) { delete(b.files, securityPath) }, errType: errors.TypeNotFound, wantErr: true},
	}
	for _, test := range tests {
		if test.skip != "" {
			t.Logf("TestLoad(%s): skipped because %s", test.name, test.skip)
			continue
		}
		base := test.base
		if base == "" {
			base = t.TempDir()
		}
		b, want := newBundle(base)
		if test.records != nil {
			test.records(b)
		}
		if err := b.write(test.files); err != nil {
			t.Fatalf("TestLoad(%s): writing the bundle: %v", test.name, err)
		}
		if test.want != nil {
			test.want(&want)
		}
		path := cmp.Or(test.path, b.dir+string(filepath.Separator)+cmp.Or(test.manifest, "manifest.pb"))
		ctx := t.Context()
		switch test.done {
		case context.Canceled:
			canceled, cancel := context.WithCancel(ctx)
			cancel()
			ctx = canceled
		case context.DeadlineExceeded:
			// The deadline has passed, so cancel cannot replace its error.
			expired, cancel := context.WithTimeout(ctx, 0)
			cancel()
			ctx = expired
		}

		before := snapshot(t, base)
		got, err := Load(ctx, path, test.opts...)
		if after := snapshot(t, base); !maps.Equal(before, after) {
			t.Errorf("TestLoad(%s): Load changed the deployment directory", test.name)
		}
		if (err != nil) != test.wantErr {
			t.Errorf("TestLoad(%s): got err == %v, wantErr == %t", test.name, err, test.wantErr)
			continue
		}
		if err != nil {
			if !reflect.DeepEqual(got, ImConfig{}) {
				t.Errorf("TestLoad(%s): got a partial configuration with an error", test.name)
			}
			// goinit.start returns this unchanged: invalid startup input is a permanent invalid argument, while
			// cancellation and operational failures keep their own types and may be retried.
			classified, ok := errors.AsType[errors.Error](err)
			permanent := errors.Is(err, errors.ErrPermanent)
			switch {
			case !ok:
				t.Errorf("TestLoad(%s): got unclassified error %v", test.name, err)
			case test.errType == errors.TypeUnknown && (classified.Category != errors.CatRequest || classified.Type != errors.TypeInvalidArgument || !permanent):
				t.Errorf("TestLoad(%s): got %v, want a permanent Request/InvalidArgument error", test.name, err)
			case test.errType != errors.TypeUnknown && (classified.Type != test.errType || permanent):
				t.Errorf("TestLoad(%s): got %v, want a %v error that is not permanent", test.name, err, test.errType)
			}
			continue
		}
		if c := got.Mutable(); !reflect.DeepEqual(c, want) {
			t.Errorf("TestLoad(%s): got %+v, want %+v", test.name, c, want)
		}
		if _, err := os.Lstat(want.TemporaryRoot); !errors.Is(err, fs.ErrNotExist) {
			t.Errorf("TestLoad(%s): got Lstat(temporary root) err == %v, want it not to exist", test.name, err)
		}
	}
}

// tokens is a blob.TokenSource that never issues a token, so constructing a Blob client cannot reach Azure.
type tokens struct{}

func (tokens) Token(context.Context, string) (blob.Token, error) {
	return blob.Token{}, errors.New("no token")
}

// TestLoadAcceptsWhatBlobAccepts requires configuration and Blob construction to agree on scope without an HTTP request.
func TestLoadAcceptsWhatBlobAccepts(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		accountURL string
		container  string
		prefix     string
		wantErr    bool
	}{
		{name: "Success: the fixture's scope, whose prefix has an empty segment", prefix: "iceflow//prod"},
		{name: "Success: the whole container", prefix: ""},
		{name: "Success: an account URL with a root path and port", accountURL: "https://127.0.0.1:10000/"},
		{name: "Success: largest account port on bracketed IPv6", accountURL: "https://[::1]:65535/"},
		{name: "Success: IPv6 account without an explicit port", accountURL: "https://[2001:db8::1234]/"},
		{name: "Error: unbracketed IPv6 tail is not an account port", accountURL: "https://2001:db8::1234/", wantErr: true},
		{name: "Error: brackets around an account DNS name", accountURL: "https://[example.invalid]/", wantErr: true},
		{name: "Error: explicit empty account port", accountURL: "https://example.invalid:", wantErr: true},
		{name: "Error: zero account port", accountURL: "https://example.invalid:0", wantErr: true},
		{name: "Error: account port exceeds TCP range", accountURL: "https://[::1]:65536", wantErr: true},
		{name: "Success: the root container", container: "$root"},
		{name: "Success: a prefix of 1022 two-byte characters", prefix: strings.Repeat("é", 1022)},
		{name: "Success: a prefix of 253 segments", prefix: strings.Repeat("a/", 252) + "a"},
		{name: "Error: an account URL with a path", accountURL: "https://example.blob.core.windows.net/warehouse", wantErr: true},
		{name: "Error: an opaque account URL", accountURL: "https:example.blob.core.windows.net", wantErr: true},
		{name: "Error: an account URL with user information", accountURL: "https://user@example.blob.core.windows.net", wantErr: true},
		{name: "Error: an http account URL", accountURL: "http://example.blob.core.windows.net", wantErr: true},
		{name: "Error: a container with consecutive hyphens", container: "ware--house", wantErr: true},
		{name: "Error: a prefix that climbs out of its tenant", prefix: "tenant/../other", wantErr: true},
		{name: "Error: a prefix with a backslash", prefix: `iceflow\prod`, wantErr: true},
		{name: "Error: a prefix with a control character", prefix: "iceflow\nprod", wantErr: true},
		{name: "Error: a prefix segment ending with a dot", prefix: "iceflow./prod", wantErr: true},
		{name: "Error: a prefix with a leading slash", prefix: "/iceflow", wantErr: true},
		{name: "Error: a prefix of 1023 characters", prefix: strings.Repeat("é", 1023), wantErr: true},
		{name: "Error: a prefix of 254 segments", prefix: strings.Repeat("a/", 253) + "a", wantErr: true},
	}
	for _, test := range tests {
		b, _ := newBundle(t.TempDir())
		n := b.node.GetNode()
		n.AccountUrl, n.Container, n.Prefix = cmp.Or(test.accountURL, n.AccountUrl), cmp.Or(test.container, n.Container), test.prefix
		if err := b.write(nil); err != nil {
			t.Fatalf("TestLoadAcceptsWhatBlobAccepts(%s): writing the bundle: %v", test.name, err)
		}
		loaded, loadErr := Load(t.Context(), filepath.Join(b.dir, "manifest.pb"))

		lifetimes := loaded.GetLifetimes()
		args := blob.NewArgs{
			AccountURL: n.AccountUrl, Container: n.Container, Prefix: n.Prefix, CredentialMode: blob.CredentialManagedIdentity,
			ManagedIdentityClientID: n.ManagedIdentityClientId, UploadTimeout: time.Minute, LeaseAcquisitions: 1,
		}
		if loadErr == nil {
			args.AccountURL, args.Container, args.Prefix = loaded.GetAccountURL(), loaded.GetContainer(), loaded.GetPrefix()
			args.UploadTimeout, args.LeaseAcquisitions = loaded.GetUploadTimeout(), lifetimes.LeaseAcquisitions
		}
		refuse := roundTripper(func(*http.Request) (*http.Response, error) {
			t.Errorf("TestLoadAcceptsWhatBlobAccepts(%s): blob.New sent a request", test.name)
			return nil, io.ErrUnexpectedEOF
		})
		_, newErr := blob.New(t.Context(), args, blob.WithTransport(refuse), blob.WithCredentials(tokens{}))
		if (loadErr != nil) != test.wantErr || (newErr != nil) != test.wantErr {
			t.Errorf("TestLoadAcceptsWhatBlobAccepts(%s): got Load err == %v and blob.New err == %v, want errors %t", test.name, loadErr, newErr, test.wantErr)
		}
	}
}

// roundTripper is an http.RoundTripper function.
type roundTripper func(*http.Request) (*http.Response, error)

func (f roundTripper) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

// Component paths in the test bundle, relative to the manifest's directory. Components are in different directories
// so that the origin of each relative path in them is visible.
const (
	nodePath      = "node/node.pb"
	securityPath  = "security/security.pb"
	resourcesPath = "resources.pb"
)

// bundle is a deployment in dir: a manifest and its components, which a test changes before writing them. files maps
// a path, relative to dir unless absolute, to its bytes, and links maps a name in dir to a symbolic link target.
type bundle struct {
	dir                                 string
	manifest, node, security, resources *configpb.ConfigurationRecord
	files                               map[string][]byte
	links                               map[string]string
}

// newBundle returns a valid deployment in base/deploy and the configuration Load returns for it. Every resource value
// is distinct, and some are the largest their Go type holds.
func newBundle(base string) (*bundle, Config) {
	const (
		clientID = "6ba7b810-9dad-41d1-80b4-00c04fd430c8"
		tenant   = "72f988bf-86f1-41af-91ab-2d7cd011db47"
		subject  = "0f8fad5b-d9cb-469f-a165-70867728950e"
		issuer   = "https://login.microsoftonline.com/72f988bf-86f1-41af-91ab-2d7cd011db47/v2.0"
		a        = "1b4e28ba-2fa1-41d2-883f-0016d3cca427"
		b        = "6fa459ea-ee8a-4ca4-894e-db77e160355e"
		c        = "7c9e6679-7425-40de-944b-e07fc1f90ae7"
	)
	dir := filepath.Join(base, "deploy")
	sep := string(filepath.Separator)
	key, root := filepath.Join(base, "keys", "server.key"), filepath.Join(base, "keys", "root-b.pem")
	seconds := func(s int64) *durationpb.Duration { return &durationpb.Duration{Seconds: s} }

	node := &configpb.Node{
		AccountUrl: "https://example.blob.core.windows.net", Container: "warehouse", Prefix: "iceflow//prod",
		CredentialMode: configpb.CredentialMode_CREDENTIAL_MODE_MANAGED_IDENTITY, ManagedIdentityClientId: clientID,
		PublicListener: ":8443", AdminListener: "0.0.0.0:9443", TemporaryRoot: "../scratch",
		Local:            wireMember("node-a", a, 1),
		BootstrapMembers: []*storagepb.Member{wireMember("node-a", a, 1), wireMember("node-b", b, 2), wireMember("node-c", c, 3)},
	}
	security := &configpb.Security{
		CertificateFile: "tls/server.crt", PrivateKeyFile: key, ClientCaFile: "tls/ca.pem",
		Issuers: []*configpb.Issuer{{TenantId: tenant, Url: issuer, Audience: "api://iceflow"}},
		Administrators: []*pb.Principal{
			{Provider: "entra", TenantId: tenant, SubjectId: subject},
			{Provider: "github", TenantId: "element-of-surprise", SubjectId: "octocat"},
		},
		RecoveryTrustRoots: []string{"roots/a.pem", root},
	}
	resources := &configpb.Resources{
		Engine:    &configpb.EngineLimits{MemoryBytes: 101, SpillBytes: 102, Threads: 103, PageRows: 104, PageBytes: 105},
		Compiler:  &configpb.CompilerLimits{Depth: 201, Nodes: math.MaxInt},
		Integrity: &configpb.IntegrityLimits{Constraints: 301, Dependencies: 302, CascadeDepth: 303, CascadeRows: math.MaxUint64, CascadeBytes: 305, ScanBytes: 306},
		Cache:     &configpb.CacheLimits{MemoryBytes: 401, DiskBytes: proto.Int64(402), Handles: 403, Flights: 404, Waiters: 405, Entries: 406},
		Cursors: &configpb.CursorLimits{
			PerPrincipal: 501, PerInstance: 502, Rows: 503, Bytes: 504, Idle: seconds(505), Lifetime: seconds(506),
			CloseTimeout: &durationpb.Duration{Seconds: 507, Nanos: 1},
		},
		Lifetimes: &configpb.LifetimeLimits{
			Readers: 601, Writers: 602, PublicationQueue: 603, ExpiryUncertainty: seconds(604), PairedSection: seconds(605),
			HardDeadline: seconds(606), PublicationWait: seconds(607), LeaseAcquisitions: 608,
		},
		Retention: &configpb.Retention{
			History: seconds(701), ResultPayload: seconds(702), OrphanGrace: seconds(703), IcebergAge: seconds(704),
			IcebergCount: 705, ControlBytes: 706,
		},
		Transactions:     &configpb.TransactionLimits{Operations: 801, RequestBytes: 802, ResultRows: 803, ResultBytes: 804, StagingBytes: 805, Deadline: seconds(806)},
		Index:            &configpb.IndexLimits{RunBytes: 901, Runs: 902, KeyBytes: 903, CodecVersion: 904},
		TemporaryStorage: &configpb.TemporaryStorage{TotalBytes: math.MaxInt64, HeadroomBytes: 1001, RaftBytes: 1002},
		// These clock bounds are distinct test values that form a valid policy with the expiry uncertainty above. They
		// describe no real deployment and are not defaults.
		Clock: &configpb.ClockLimits{
			ServerTimeError: &durationpb.Duration{Seconds: 1, Nanos: 201}, MaxRateErrorPpm: proto.Uint32(1202),
			MaxSampleAge: seconds(1203), HostSuspensionDisabled: true,
		},
		QueryConcurrency: 1101, UploadConcurrency: 1102,
		FetchTimeout: seconds(1103), UploadTimeout: seconds(1104), ResolutionTimeout: seconds(1105), MaintenanceInterval: seconds(1106),
	}
	bun := &bundle{
		dir: dir,
		manifest: &configpb.ConfigurationRecord{FormatVersion: 1, Body: &configpb.ConfigurationRecord_Manifest{Manifest: &configpb.Manifest{
			Node: &configpb.ComponentRef{Path: nodePath}, Security: &configpb.ComponentRef{Path: securityPath},
			Resources: &configpb.ComponentRef{Path: resourcesPath},
		}}},
		node:      &configpb.ConfigurationRecord{FormatVersion: 1, Body: &configpb.ConfigurationRecord_Node{Node: node}},
		security:  &configpb.ConfigurationRecord{FormatVersion: 1, Body: &configpb.ConfigurationRecord_Security{Security: security}},
		resources: &configpb.ConfigurationRecord{FormatVersion: 1, Body: &configpb.ConfigurationRecord_Resources{Resources: resources}},
		files:     map[string][]byte{},
		links:     map[string]string{},
	}

	want := Config{
		AccountURL: "https://example.blob.core.windows.net", Container: "warehouse", Prefix: "iceflow//prod",
		CredentialMode: blob.CredentialManagedIdentity, ManagedIdentityClientID: clientID,
		PublicEndpoint: ":8443", AdminEndpoint: "0.0.0.0:9443",
		CertificateFile: dir + sep + "security/tls/server.crt", PrivateKeyFile: key, ClientCAFile: dir + sep + "security/tls/ca.pem",
		TemporaryRoot: dir + sep + "node/../scratch",
		Local:         nativeMember("node-a", a, 1),
		Members:       immutable.NewSlice([]cluster.Member{nativeMember("node-a", a, 1), nativeMember("node-b", b, 2), nativeMember("node-c", c, 3)}),
		TrustRoots:    immutable.NewSlice([]string{dir + sep + "security/roots/a.pem", root}),
		Issuers:       immutable.NewSlice([]entra.Issuer{{TenantID: tenant, URL: issuer, Audience: "api://iceflow"}}),
		Administrators: immutable.NewSlice([]model.Principal{
			{Provider: "entra", TenantID: tenant, SubjectID: subject},
			{Provider: "github", TenantID: "element-of-surprise", SubjectID: "octocat"},
		}),
		Engine:    engine.Limits{MemoryBytes: 101, SpillBytes: 102, Threads: 103, PageRows: 104, PageBytes: 105},
		Compiler:  compile.Limits{Depth: 201, Nodes: math.MaxInt},
		Integrity: integrity.Limits{Constraints: 301, Dependencies: 302, CascadeDepth: 303, CascadeRows: math.MaxUint64, CascadeBytes: 305, ScanBytes: 306},
		Cache:     CacheLimits{MemoryBytes: 401, DiskBytes: 402, Handles: 403, Flights: 404, Waiters: 405, Entries: 406},
		TemporaryStorage: TemporaryStorageLimits{
			TotalBytes: math.MaxInt64, HeadroomBytes: 1001, RaftBytes: 1002,
		},
		Cursors: query.Limits{
			PerPrincipal: 501, PerInstance: 502, Rows: 503, Bytes: 504, Idle: 505 * time.Second, Lifetime: 506 * time.Second,
			CloseTimeout: 507*time.Second + time.Nanosecond,
		},
		Lifetimes: LifetimeLimits{
			Readers: 601, Writers: 602, PublicationQueue: 603, ExpiryUncertainty: 604 * time.Second,
			PairedSection: 605 * time.Second, HardDeadline: 606 * time.Second, PublicationWait: 607 * time.Second,
			LeaseAcquisitions: 608,
		},
		Retention: Retention{
			History: 701 * time.Second, ResultPayload: 702 * time.Second, OrphanGrace: 703 * time.Second,
			IcebergAge: 704 * time.Second, IcebergCount: 705, ControlBytes: 706,
		},
		Clock: ClockLimits{
			ServerTimeError: isset.Int64{}.Set(int64(time.Second + 201)), MaxRateErrorPPM: isset.Uint32{}.Set(1202),
			MaxSampleAge: 1203 * time.Second, HostSuspensionDisabled: true,
		},
		QueryConcurrency:  1101,
		UploadConcurrency: 1102,
		FetchTimeout:      1103 * time.Second,
		UploadTimeout:     1104 * time.Second,
		ResolutionTimeout: 1105 * time.Second,
		Transactions: transaction.Limits{
			Operations: 801, RequestBytes: 802, ResultRows: 803, ResultBytes: 804, StagingBytes: 805, Deadline: 806 * time.Second,
		},
		MaintenanceInterval: 1106 * time.Second,
		IndexRunBytes:       901,
		IndexRuns:           902,
		IndexKeyBytes:       903,
		IndexCodec:          904,
	}
	return bun, want
}

// wireMember and nativeMember describe the same configured member, whose advertised endpoints are named for node.
func wireMember(node, incarnation string, replica uint64) *storagepb.Member {
	return &storagepb.Member{
		NodeId: node, ProcessIncarnation: incarnation, ReplicaId: replica, Endpoint: node + ".example:7443",
		RaftEndpoint: node + ".example:7444", Weight: uint32(replica),
	}
}

func nativeMember(node, incarnation string, replica uint64) cluster.Member {
	owner := model.Owner{Node: model.NodeID(node), Incarnation: incarnation, ReplicaID: replica, Endpoint: node + ".example:7443"}
	return cluster.Member{Owner: owner, RaftEndpoint: node + ".example:7444", Weight: uint32(replica)}
}

// put sets the bytes of the file at path and the digest in each manifest reference to it.
func (b *bundle) put(path string, data []byte) {
	b.files[path] = data
	sum := sha256.Sum256(data)
	m := b.manifest.GetManifest()
	for _, ref := range []*configpb.ComponentRef{m.GetNode(), m.GetSecurity(), m.GetResources()} {
		if ref != nil && ref.Path == path {
			ref.Sha256 = hex.EncodeToString(sum[:])
		}
	}
}

// move moves the file that ref names to path, which ref then names.
func (b *bundle) move(ref *configpb.ComponentRef, path string) {
	b.files[path] = b.files[ref.GetPath()]
	delete(b.files, ref.GetPath())
	ref.Path = path
}

// link adds name, a symbolic link in dir to the file that ref names, and makes ref name the link.
func (b *bundle) link(ref *configpb.ComponentRef, name string) {
	b.links[name] = ref.GetPath()
	ref.Path = name
}

// write encodes each referenced component and records its digest, lets files change the result, then encodes the
// manifest as manifest.pb and creates every file and link.
func (b *bundle) write(files func(*bundle)) error {
	m := b.manifest.GetManifest()
	components := []struct {
		ref    *configpb.ComponentRef
		record *configpb.ConfigurationRecord
	}{{m.GetNode(), b.node}, {m.GetSecurity(), b.security}, {m.GetResources(), b.resources}}
	for _, c := range components {
		if c.ref == nil {
			continue
		}
		data, err := proto.Marshal(c.record)
		if err != nil {
			return err
		}
		b.put(c.ref.GetPath(), data)
	}
	if files != nil {
		files(b)
	}
	data, err := proto.Marshal(b.manifest)
	if err != nil {
		return err
	}
	b.files["manifest.pb"] = data
	for p, data := range b.files {
		if !filepath.IsAbs(p) {
			p = filepath.Join(b.dir, p)
		}
		// Arguments are evaluated in order, so the directory exists before the file is written.
		if err := errors.Join(os.MkdirAll(filepath.Dir(p), 0o700), os.WriteFile(p, data, 0o600)); err != nil {
			return err
		}
	}
	for name, target := range b.links {
		if err := os.Symlink(target, filepath.Join(b.dir, name)); err != nil {
			return err
		}
	}
	return nil
}

// snapshot describes every entry beneath base: each directory, each file's bytes and each link's target.
func snapshot(t *testing.T, base string) map[string]string {
	t.Helper()
	entries := map[string]string{}
	err := filepath.WalkDir(base, func(p string, d fs.DirEntry, err error) error {
		switch {
		case err != nil:
			return err
		case d.Type()&fs.ModeSymlink != 0:
			target, err := os.Readlink(p)
			entries[p] = "link to " + target
			return err
		case d.IsDir():
			entries[p] = "directory"
			return nil
		}
		data, err := os.ReadFile(p)
		entries[p] = "file holding " + string(data)
		return err
	})
	if err != nil {
		t.Fatalf("snapshot(%s): %v", base, err)
	}
	return entries
}

func TestFileError(t *testing.T) {
	t.Parallel()
	pathErr := func(errno syscall.Errno) error { return &fs.PathError{Op: "openat", Path: "node.pb", Err: errno} }
	tests := []struct {
		name      string
		err       error
		cat       errors.Category
		typ       errors.Type
		permanent bool
	}{
		{name: "Error: cancellation", err: fmt.Errorf("reading: %w", context.Canceled), cat: errors.CatRequest, typ: errors.TypeCanceled},
		{name: "Error: an expired deadline", err: context.DeadlineExceeded, cat: errors.CatRequest, typ: errors.TypeDeadlineExceeded},
		{name: "Error: a missing file, which may yet be published", err: pathErr(syscall.ENOENT), cat: errors.CatStorage, typ: errors.TypeNotFound},
		{name: "Error: denied access", err: pathErr(syscall.EACCES), cat: errors.CatStorage, typ: errors.TypeUnauthorized, permanent: true},
		{name: "Error: an operation that is not permitted", err: pathErr(syscall.EPERM), cat: errors.CatStorage, typ: errors.TypeUnauthorized, permanent: true},
		{name: "Error: a path through a file", err: pathErr(syscall.ENOTDIR), cat: errors.CatRequest, typ: errors.TypeInvalidArgument, permanent: true},
		{name: "Error: an I/O failure", err: pathErr(syscall.EIO), cat: errors.CatStorage, typ: errors.TypeTemporaryUnavailable},
		{name: "Error: too many open files", err: pathErr(syscall.EMFILE), cat: errors.CatStorage, typ: errors.TypeTemporaryUnavailable},
		{name: "Error: an unexpected errno", err: pathErr(syscall.EXDEV), cat: errors.CatInternal, typ: errors.TypeInternal},
		{name: "Error: a refusal without an errno", err: errors.New("not a regular file"), cat: errors.CatRequest, typ: errors.TypeInvalidArgument, permanent: true},
	}
	for _, test := range tests {
		got := fileError(t.Context(), test.err)
		classified, ok := errors.AsType[errors.Error](got)
		switch {
		case !ok || classified.Category != test.cat || classified.Type != test.typ:
			t.Errorf("TestFileError(%s): got %v, want a %v/%v error", test.name, got, test.cat, test.typ)
		case errors.Is(got, errors.ErrPermanent) != test.permanent:
			t.Errorf("TestFileError(%s): got permanent == %t, want %t", test.name, !test.permanent, test.permanent)
		case !errors.Is(got, test.err):
			t.Errorf("TestFileError(%s): got %v, which does not keep its cause", test.name, got)
		}
	}
}

func TestWithClose(t *testing.T) {
	t.Parallel()
	closeErr := &fs.PathError{Op: "close", Path: "deploy", Err: syscall.EIO}
	invalid := errors.ErrInvalidArgument(t.Context(), errors.New("invalid component"))
	tests := []struct {
		name      string
		err       error
		typ       errors.Type
		permanent bool
	}{
		{name: "Error: a close failure alone is classified by its own cause", typ: errors.TypeTemporaryUnavailable},
		{name: "Error: a close failure keeps the earlier error's classification", err: invalid, typ: errors.TypeInvalidArgument, permanent: true},
	}
	for _, test := range tests {
		got := withClose(t.Context(), test.err, closeErr)
		classified, ok := errors.AsType[errors.Error](got)
		switch {
		case !ok || classified.Type != test.typ || errors.Is(got, errors.ErrPermanent) != test.permanent:
			t.Errorf("TestWithClose(%s): got %v, want a %v error with permanent == %t", test.name, got, test.typ, test.permanent)
		case !errors.Is(got, closeErr) || (test.err != nil && !errors.Is(got, test.err)):
			t.Errorf("TestWithClose(%s): got %v, which does not keep every cause", test.name, got)
		}
	}
}

func TestCheckEndpoint(t *testing.T) {
	t.Parallel()
	label := strings.Repeat("a", 63)
	// longest is a host name of the largest length, 253 bytes: three 63-byte labels and a 61-byte label.
	longest := strings.Join([]string{label, label, label, label[:61]}, ".")
	tests := []struct {
		name    string
		addr    string
		wantErr bool
	}{
		{name: "Success: the longest host name, with 63-byte labels and a trailing dot", addr: longest + ".:7443"},
		{name: "Success: underscores, digits and either case at the ends of labels", addr: "_grpc.1Node.EXAMPLE_:7443"},
		{name: "Success: an IPv6 zone of RFC 6874 unreserved characters", addr: "[fe80::1%Eth0.1_~-]:7443"},
		{name: "Error: a 64-byte label", addr: label + "a.example:7443", wantErr: true},
		{name: "Error: a host name longer than 253 bytes", addr: longest + "a:7443", wantErr: true},
		{name: "Error: a label that starts with a hyphen", addr: "-node.example:7443", wantErr: true},
		{name: "Error: a label that ends with a hyphen", addr: "node-.example:7443", wantErr: true},
		{name: "Error: an empty label", addr: "node..example:7443", wantErr: true},
		{name: "Error: only digits and dots, which some resolvers read as an IPv4 address", addr: "127.1:7443", wantErr: true},
		{name: "Error: a control character", addr: "node\t.example:7443", wantErr: true},
		{name: "Error: a non-ASCII letter", addr: "nöde.example:7443", wantErr: true},
		{name: "Error: an IPv6 zone with a space", addr: "[fe80::1%eth 0]:7443", wantErr: true},
		{name: "Error: brackets around a host name", addr: "[node.example]:7443", wantErr: true},
	}
	for _, test := range tests {
		if err := checkEndpoint(test.addr); (err != nil) != test.wantErr {
			t.Errorf("TestCheckEndpoint(%s): got err == %v, wantErr == %t", test.name, err, test.wantErr)
		}
	}
}

func TestValidateResources(t *testing.T) {
	t.Parallel()
	const (
		total    = 16 * sizes.GiB
		headroom = sizes.GiB
		usable   = total - headroom
	)
	// valid sets every resource limit and leaves the other fields zero; validateResources does not check them.
	valid := Config{
		Engine: engine.Limits{
			MemoryBytes: sizes.GiB, SpillBytes: 4 * sizes.GiB, Threads: 4, PageRows: 1024, PageBytes: sizes.MiB,
		},
		Compiler: compile.Limits{Depth: 32, Nodes: 1024},
		Integrity: integrity.Limits{
			Constraints: 64, Dependencies: 256, CascadeDepth: 8, CascadeRows: 4096, CascadeBytes: sizes.MiB,
			ScanBytes: sizes.MiB,
		},
		Cache: CacheLimits{MemoryBytes: sizes.GiB, DiskBytes: 4 * sizes.GiB, Handles: 256, Flights: 16, Waiters: 64, Entries: 1024},
		TemporaryStorage: TemporaryStorageLimits{
			TotalBytes: total, HeadroomBytes: headroom, RaftBytes: 2 * sizes.GiB,
		},
		Cursors: query.Limits{
			PerPrincipal: 4, PerInstance: 64, Rows: 1024, Bytes: sizes.MiB, Idle: time.Minute, Lifetime: time.Hour,
			CloseTimeout: time.Second,
		},
		Lifetimes: LifetimeLimits{
			Readers: 256, Writers: 64, PublicationQueue: 16, ExpiryUncertainty: time.Second, PairedSection: time.Second,
			HardDeadline: time.Minute, PublicationWait: time.Second, LeaseAcquisitions: 4096,
		},
		Retention: Retention{
			History: 24 * time.Hour, ResultPayload: time.Hour, OrphanGrace: time.Hour, IcebergAge: 24 * time.Hour,
			IcebergCount: 4, ControlBytes: sizes.GiB,
		},
		QueryConcurrency:  8,
		UploadConcurrency: 8,
		FetchTimeout:      time.Second,
		UploadTimeout:     time.Minute,
		ResolutionTimeout: time.Minute,
		Transactions: transaction.Limits{
			Operations: 64, RequestBytes: sizes.MiB, ResultRows: 1024, ResultBytes: sizes.MiB, StagingBytes: sizes.GiB,
			Deadline: time.Minute,
		},
		MaintenanceInterval: time.Hour,
		IndexRunBytes:       64 * sizes.MiB,
		IndexRuns:           16,
		IndexKeyBytes:       sizes.KiB,
		IndexCodec:          1,
	}

	tests := []struct {
		name    string
		change  func(*Config)
		wantErr bool
	}{
		{name: "Success: every limit is positive and within its bound"},
		{name: "Success: a zero disk-cache budget disables the disk tier", change: func(c *Config) { c.Cache.DiskBytes = 0 }},
		{name: "Success: a cursor quota and idle timeout may equal their bounds", change: func(c *Config) { c.Cursors.PerPrincipal, c.Cursors.Idle = c.Cursors.PerInstance, c.Cursors.Lifetime }},
		{
			name: "Success: each disk ceiling may equal usable temporary storage even though together they exceed it",
			change: func(c *Config) {
				c.Engine.SpillBytes, c.Transactions.StagingBytes = usable, usable
				c.Cache.DiskBytes, c.TemporaryStorage.RaftBytes = usable, usable
			},
		},
		{name: "Error: a negative disk-cache budget", change: func(c *Config) { c.Cache.DiskBytes = -1 }, wantErr: true},
		{name: "Error: a zero memory-cache budget, which has no disabled state", change: func(c *Config) { c.Cache.MemoryBytes = 0 }, wantErr: true},
		{name: "Error: a zero cache entry count, which Handles does not stand in for", change: func(c *Config) { c.Cache.Entries = 0 }, wantErr: true},
		{name: "Error: a zero required count", change: func(c *Config) { c.QueryConcurrency = 0 }, wantErr: true},
		{name: "Error: a negative duration", change: func(c *Config) { c.Retention.OrphanGrace = -time.Hour }, wantErr: true},
		{name: "Error: a zero index codec version", change: func(c *Config) { c.IndexCodec = 0 }, wantErr: true},
		{name: "Error: a per-principal cursor quota above the per-instance quota", change: func(c *Config) { c.Cursors.PerPrincipal = c.Cursors.PerInstance + 1 }, wantErr: true},
		{name: "Error: a cursor idle timeout above the cursor lifetime", change: func(c *Config) { c.Cursors.Idle = c.Cursors.Lifetime + time.Nanosecond }, wantErr: true},
		{name: "Error: zero temporary-storage headroom", change: func(c *Config) { c.TemporaryStorage.HeadroomBytes = 0 }, wantErr: true},
		{name: "Error: headroom equal to total temporary storage", change: func(c *Config) { c.TemporaryStorage.HeadroomBytes = total }, wantErr: true},
		{
			// Comparing spill plus headroom with the total would overflow and wrongly accept this.
			name: "Error: a spill ceiling one byte above usable storage when total storage is the int64 maximum",
			change: func(c *Config) {
				c.TemporaryStorage.TotalBytes, c.Engine.SpillBytes = math.MaxInt64, math.MaxInt64-headroom+1
			},
			wantErr: true,
		},
		{name: "Error: a staging ceiling above usable temporary storage", change: func(c *Config) { c.Transactions.StagingBytes = usable + 1 }, wantErr: true},
		{name: "Error: a disk-cache ceiling above usable temporary storage", change: func(c *Config) { c.Cache.DiskBytes = usable + 1 }, wantErr: true},
		{name: "Error: a Raft ceiling above usable temporary storage", change: func(c *Config) { c.TemporaryStorage.RaftBytes = usable + 1 }, wantErr: true},
	}
	for _, test := range tests {
		c := valid
		if test.change != nil {
			test.change(&c)
		}
		if err := validateResources(c); (err != nil) != test.wantErr {
			t.Errorf("TestValidateResources(%s): got err == %v, wantErr == %t", test.name, err, test.wantErr)
		}
	}
}

func TestValidateCredentials(t *testing.T) {
	t.Parallel()
	const id = "0f8fad5b-d9cb-469f-a165-70867728950e"

	tests := []struct {
		name    string
		mode    blob.CredentialMode
		id      string
		wantErr bool
	}{
		{name: "Success: the default chain without a client ID", mode: blob.CredentialDefaultChain},
		{name: "Success: system-assigned managed identity without a client ID", mode: blob.CredentialManagedIdentity},
		{name: "Success: user-assigned managed identity with a canonical client ID", mode: blob.CredentialManagedIdentity, id: id},
		{name: "Error: an unspecified credential mode", wantErr: true},
		{name: "Error: an unknown credential mode", mode: 3, wantErr: true},
		{name: "Error: the default chain with a client ID", mode: blob.CredentialDefaultChain, id: id, wantErr: true},
		{name: "Error: an uppercase client ID", mode: blob.CredentialManagedIdentity, id: strings.ToUpper(id), wantErr: true},
		{name: "Error: a URN client ID", mode: blob.CredentialManagedIdentity, id: "urn:uuid:" + id, wantErr: true},
		{name: "Error: a braced client ID", mode: blob.CredentialManagedIdentity, id: "{" + id + "}", wantErr: true},
		{name: "Error: a client ID without hyphens", mode: blob.CredentialManagedIdentity, id: strings.ReplaceAll(id, "-", ""), wantErr: true},
		{name: "Error: a client ID with a non-hexadecimal digit", mode: blob.CredentialManagedIdentity, id: "0f8fad5b-d9cb-469f-a165-70867728950g", wantErr: true},
		{name: "Error: the nil UUID as a client ID", mode: blob.CredentialManagedIdentity, id: "00000000-0000-0000-0000-000000000000", wantErr: true},
	}
	for _, test := range tests {
		err := validateCredentials(Config{CredentialMode: test.mode, ManagedIdentityClientID: test.id})
		if (err != nil) != test.wantErr {
			t.Errorf("TestValidateCredentials(%s): got err == %v, wantErr == %t", test.name, err, test.wantErr)
		}
	}
}

func TestReadInRoot(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	rootDir := filepath.Join(dir, "root")
	content := []byte("record\x00\xff bytes\n")
	// Arguments are evaluated in order, so the root exists before entries are created in it.
	err := errors.Join(
		os.MkdirAll(filepath.Join(rootDir, "dir"), 0o700),
		os.WriteFile(filepath.Join(rootDir, "component.pb"), content, 0o600),
		os.WriteFile(filepath.Join(dir, "outside.pb"), content, 0o600),
		os.Symlink("component.pb", filepath.Join(rootDir, "inside.pb")),
		os.Symlink(filepath.Join("..", "outside.pb"), filepath.Join(rootDir, "escape.pb")),
	)
	if err != nil {
		t.Fatalf("TestReadInRoot: creating fixtures: %v", err)
	}
	root, err := os.OpenRoot(rootDir)
	if err != nil {
		t.Fatalf("TestReadInRoot: %v", err)
	}
	t.Cleanup(func() { root.Close() })
	limit := int64(len(content))

	tests := []struct {
		name     string
		file     string
		limit    int64
		canceled bool
		wantErr  bool
	}{
		{name: "Success: exact bytes at the limit", file: "component.pb", limit: limit},
		{name: "Success: a symbolic link that stays in the root", file: "inside.pb", limit: limit},
		{name: "Error: one byte over the limit", file: "component.pb", limit: limit - 1, wantErr: true},
		{name: "Error: an absolute name", file: filepath.Join(rootDir, "component.pb"), limit: limit, wantErr: true},
		{name: "Error: a name that escapes through ..", file: filepath.Join("..", "outside.pb"), limit: limit, wantErr: true},
		{name: "Error: a symbolic link that escapes the root", file: "escape.pb", limit: limit, wantErr: true},
		{name: "Error: a directory", file: "dir", limit: limit, wantErr: true},
		{name: "Error: a canceled context", file: "component.pb", limit: limit, canceled: true, wantErr: true},
	}
	for _, test := range tests {
		ctx := t.Context()
		if test.canceled {
			canceled, cancel := context.WithCancel(ctx)
			cancel()
			ctx = canceled
		}
		got, err := readInRoot(ctx, root, test.file, test.limit)
		if (err != nil) != test.wantErr {
			t.Errorf("TestReadInRoot(%s): got err == %v, wantErr == %t", test.name, err, test.wantErr)
			continue
		}
		if err == nil && !bytes.Equal(got, content) {
			t.Errorf("TestReadInRoot(%s): got %q, want %q", test.name, got, content)
		}
	}
}

// TestReadFile checks the size, cancellation, read and close outcomes of one opened regular file.
func TestReadFile(t *testing.T) {
	t.Parallel()
	pathErr := func(op string, errno syscall.Errno) error { return &fs.PathError{Op: op, Path: "node.pb", Err: errno} }
	tests := []struct {
		name        string
		size        int64  // reported by Stat
		data        string // returned by Read
		limit       int64
		readErr     error
		closeErr    error
		cancel      bool
		cancelClose bool
		class       errors.Type // if set, the type of the loader's classification of the error
		permanent   bool        // whether that classification is permanent
		wantErr     bool
	}{
		{name: "Success: a file that grew after Stat yields the bytes actually read", size: 2, data: "abcd", limit: 4},
		{name: "Error: a file that grew past the limit after Stat", size: 2, data: "abcde", limit: 4, wantErr: true},
		{name: "Error: a limit too large to detect growth", size: 2, data: "abcd", limit: math.MaxInt64, wantErr: true},
		{name: "Error: a read failure", size: 2, data: "abcd", limit: 4, readErr: errors.New("read"), wantErr: true},
		{
			name: "Error: a close failure after a complete read discards the data and is classified alone",
			size: 2, data: "abcd", limit: 4, closeErr: pathErr("close", syscall.EIO), class: errors.TypeTemporaryUnavailable,
			wantErr: true,
		},
		{
			name: "Error: a close failure keeps the permanent class of the refusal of a file that is too large",
			size: 5, data: "abcde", limit: 4, closeErr: pathErr("close", syscall.EIO), class: errors.TypeInvalidArgument,
			permanent: true, wantErr: true,
		},
		{
			name: "Error: a close failure keeps the class of an operational read failure",
			size: 2, data: "abcd", limit: 4, readErr: pathErr("read", syscall.EIO), closeErr: pathErr("close", syscall.EACCES),
			class: errors.TypeTemporaryUnavailable, wantErr: true,
		},
		{name: "Error: cancellation between reads", size: 2, data: "abcd", limit: 4, cancel: true, class: errors.TypeCanceled, wantErr: true},
		{name: "Error: cancellation on the final EOF", limit: 4, cancel: true, class: errors.TypeCanceled, wantErr: true},
		{name: "Error: cancellation during successful close", data: "abcd", limit: 4, cancelClose: true, class: errors.TypeCanceled, wantErr: true},
		{name: "Error: close failure during cancellation remains a storage failure", data: "abcd", limit: 4,
			cancelClose: true, closeErr: pathErr("close", syscall.EIO), class: errors.TypeTemporaryUnavailable, wantErr: true},
		{name: "Error: no progress is a storage failure, not invalid file contents", limit: 4, readErr: io.ErrNoProgress,
			class: errors.TypeTemporaryUnavailable, wantErr: true},
	}
	for _, test := range tests {
		ctx, cancel := context.WithCancel(t.Context())
		f := &fakeFile{size: test.size, data: strings.NewReader(test.data), readErr: test.readErr, closeErr: test.closeErr}
		if test.cancel {
			f.cancel = cancel
		}
		if test.cancelClose {
			f.onClose = cancel
		}
		got, err := readFile(ctx, f, test.limit)
		cancel()
		if !f.closed {
			t.Errorf("TestReadFile(%s): file was not closed", test.name)
		}
		switch {
		case (err != nil) != test.wantErr:
			t.Errorf("TestReadFile(%s): got err == %v, wantErr == %t", test.name, err, test.wantErr)
			continue
		case err != nil && got != nil:
			t.Errorf("TestReadFile(%s): got %q with an error", test.name, got)
		case err == nil && string(got) != test.data:
			t.Errorf("TestReadFile(%s): got %q, want %q", test.name, got, test.data)
		}
		if test.class == errors.TypeUnknown {
			continue
		}
		// The loader names what it was reading and classifies the result with fileError.
		classified := fileError(ctx, fmt.Errorf("reading the node component: %w", err))
		e, _ := errors.AsType[errors.Error](classified)
		switch {
		case e.Type != test.class || errors.Is(classified, errors.ErrPermanent) != test.permanent:
			t.Errorf("TestReadFile(%s): got %v, want a %v error with permanent == %t", test.name, classified, test.class, test.permanent)
		case (test.readErr != nil && !errors.Is(classified, test.readErr)) || (test.closeErr != nil && !errors.Is(classified, test.closeErr)):
			t.Errorf("TestReadFile(%s): got %v, which does not keep every cause", test.name, classified)
		}
	}
}

// fakeFile is a regular fs.File whose Stat size and Read and Close results are set by a test.
type fakeFile struct {
	size     int64
	data     io.Reader
	readErr  error // replaces io.EOF after data
	closeErr error
	cancel   func() // called by each Read
	onClose  func()
	closed   bool
}

func (f *fakeFile) Stat() (fs.FileInfo, error) { return fakeInfo{size: f.size}, nil }

func (f *fakeFile) Read(p []byte) (int, error) {
	if f.cancel != nil {
		f.cancel()
	}
	n, err := f.data.Read(p)
	if err == io.EOF && f.readErr != nil {
		err = f.readErr
	}
	return n, err
}

// Close records release and runs the optional cancellation hook before returning the scheduled close result.
func (f *fakeFile) Close() error {
	f.closed = true
	if f.onClose != nil {
		f.onClose()
	}
	return f.closeErr
}

// fakeInfo describes a regular file; readFile calls no FileInfo method besides Mode and Size.
type fakeInfo struct {
	fs.FileInfo
	size int64
}

func (i fakeInfo) Mode() fs.FileMode { return 0 }

func (i fakeInfo) Size() int64 { return i.size }

func TestDecodeStrict(t *testing.T) {
	t.Parallel()
	// nest puts leaf at the bottom of depth nested lists, two messages per level.
	nest := func(depth int, leaf *structpb.Value) *structpb.ListValue {
		list := &structpb.ListValue{Values: []*structpb.Value{leaf}}
		for range depth - 1 {
			list = &structpb.ListValue{Values: []*structpb.Value{structpb.NewListValue(list)}}
		}
		return list
	}
	marshal := func(m proto.Message) []byte {
		data, err := proto.Marshal(m)
		if err != nil {
			t.Fatalf("TestDecodeStrict: %v", err)
		}
		return data
	}
	valid := nest(3, structpb.NewNullValue())
	data := marshal(valid)
	unknownField := structpb.NewNullValue()
	unknownField.ProtoReflect().SetUnknown(protowire.AppendVarint(protowire.AppendTag(nil, 99, protowire.VarintType), 1))
	unknownEnum := &structpb.Value{Kind: &structpb.Value_NullValue{NullValue: 99}}
	mapped := structpb.NewStructValue(&structpb.Struct{Fields: map[string]*structpb.Value{"key": structpb.NewNullValue()}})
	// The v1 limit is 16 messages, counting the outermost. Eight levels reach it; an empty list value, which is still
	// encoded and decoded, adds a 17th.
	atLimit := nest(8, structpb.NewNullValue())
	pastLimit := nest(8, structpb.NewListValue(&structpb.ListValue{}))

	tests := []struct {
		name    string
		data    []byte
		want    *structpb.ListValue
		wantErr bool
	}{
		{name: "Success: nested lists ending in a known enum number", data: data, want: valid},
		{name: "Success: nesting 16 messages deep, the v1 limit", data: marshal(atLimit), want: atLimit},
		{name: "Error: a truncated encoding", data: data[:len(data)-1], wantErr: true},
		{name: "Error: an unknown field in the innermost message", data: marshal(nest(3, unknownField)), wantErr: true},
		{name: "Error: an unknown enum number in the innermost message", data: marshal(nest(3, unknownEnum)), wantErr: true},
		{name: "Error: a map, whose entries can hide unknown fields", data: marshal(nest(3, mapped)), wantErr: true},
		{name: "Error: nesting 17 messages deep, one past the v1 limit", data: marshal(pastLimit), wantErr: true},
		{name: "Error: nesting past the decode depth", data: marshal(nest(decodeDepth, structpb.NewNullValue())), wantErr: true},
	}
	for _, test := range tests {
		got := &structpb.ListValue{}
		err := decodeStrict(test.data, got)
		if (err != nil) != test.wantErr {
			t.Errorf("TestDecodeStrict(%s): got err == %v, wantErr == %t", test.name, err, test.wantErr)
			continue
		}
		if err == nil && !proto.Equal(got, test.want) {
			t.Errorf("TestDecodeStrict(%s): got %v, want %v", test.name, got, test.want)
		}
	}
}

func TestToInt(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		v       uint64
		want    int
		wantErr bool
	}{
		{name: "Success: zero is kept for validateResources to reject"},
		{name: "Success: the largest int", v: math.MaxInt, want: math.MaxInt},
		{name: "Error: one more than the largest int", v: math.MaxInt + 1, wantErr: true},
	}
	for _, test := range tests {
		got, err := toInt(test.v)
		if (err != nil) != test.wantErr {
			t.Errorf("TestToInt(%s): got err == %v, wantErr == %t", test.name, err, test.wantErr)
			continue
		}
		if err == nil && got != test.want {
			t.Errorf("TestToInt(%s): got %d, want %d", test.name, got, test.want)
		}
	}
}

func TestToDuration(t *testing.T) {
	t.Parallel()
	// The time.Duration bounds are 9223372036.854775807 and -9223372036.854775808 seconds, written out rather than
	// derived so the cases do not share the conversion's arithmetic.
	tests := []struct {
		name    string
		d       *durationpb.Duration
		want    time.Duration
		wantErr bool
	}{
		{name: "Success: subsecond nanoseconds are kept exactly", d: &durationpb.Duration{Seconds: 1, Nanos: 1}, want: time.Second + time.Nanosecond},
		{name: "Success: zero is kept for validateResources to reject", d: &durationpb.Duration{}},
		{name: "Success: the largest time.Duration", d: &durationpb.Duration{Seconds: 9223372036, Nanos: 854775807}, want: math.MaxInt64},
		{name: "Success: the smallest time.Duration", d: &durationpb.Duration{Seconds: -9223372036, Nanos: -854775808}, want: math.MinInt64},
		{name: "Error: one nanosecond above the largest time.Duration", d: &durationpb.Duration{Seconds: 9223372036, Nanos: 854775808}, wantErr: true},
		{name: "Error: one nanosecond below the smallest time.Duration", d: &durationpb.Duration{Seconds: -9223372036, Nanos: -854775809}, wantErr: true},
		{name: "Error: whole seconds above the largest time.Duration", d: &durationpb.Duration{Seconds: 9223372037}, wantErr: true},
		{name: "Error: whole seconds below the smallest time.Duration", d: &durationpb.Duration{Seconds: -9223372037}, wantErr: true},
		{name: "Error: a missing duration", wantErr: true},
		{name: "Error: seconds and nanos with different signs", d: &durationpb.Duration{Seconds: 1, Nanos: -1}, wantErr: true},
	}
	for _, test := range tests {
		got, err := toDuration(test.d)
		if (err != nil) != test.wantErr {
			t.Errorf("TestToDuration(%s): got err == %v, wantErr == %t", test.name, err, test.wantErr)
			continue
		}
		if err == nil && got != test.want {
			t.Errorf("TestToDuration(%s): got %v, want %v", test.name, got, test.want)
		}
	}
}
