package blob_test

import (
	"bufio"
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/xml"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
	"time"

	"github.com/gostdlib/base/concurrency/sync"

	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/model"
)

const (
	account   = "https://example.blob.core.windows.net"
	container = "warehouse"
	prefix    = "iceflow"
	token     = "test-token"
)

// credentials is a TokenSource that always returns a valid bearer token.
type credentials struct{}

func (credentials) Token(context.Context, string) (blob.Token, error) {
	return blob.Token{Value: token, ExpiresAt: time.Now().Add(time.Hour)}, nil
}

// digest is the SHA-256 of data as Put and the stored metadata express it.
func digest(data []byte) model.Digest {
	return model.Digest(sha256.Sum256(data))
}

// stored is one blob in the fake service.
type stored struct {
	data      []byte
	etag      string
	metadata  map[string]string
	modified  time.Time
	lease     string
	directory bool
}

// service is an in-memory Azure Blob container named warehouse. It implements the REST operations the adapter
// sends: Get Blob, Put Blob, Put Block, Put Block List, Delete Blob, Lease Blob and List Blobs, with ETag and lease
// conditions. Leases never expire.
type service struct {
	mu       sync.Mutex
	blobs    map[string]*stored
	blocks   map[stagedBlock][]byte
	versions int
	requests int
	// pageSize is the number of blobs one List Blobs page holds.
	pageSize int
	// fault, when set, may answer a request with an error status and Azure error code instead of serving it.
	fault func(*http.Request) (int, string)
}

// stagedBlock identifies an uncommitted block by its blob's full name and its block ID.
type stagedBlock struct {
	name, id string
}

func newService() *service {
	return &service{blobs: map[string]*stored{}, blocks: map[stagedBlock][]byte{}, pageSize: 2}
}

// seed stores data at the full blob name with the adapter's digest metadata and returns its ETag.
func (s *service) seed(name string, data []byte) string {
	return s.seedMetadata(name, data, map[string]string{}, true)
}

// seedMetadata stores data at the full blob name with metadata, adding the correct digest when withDigest is set.
func (s *service) seedMetadata(name string, data []byte, metadata map[string]string, withDigest bool) string {
	s.mu.Lock()
	defer s.mu.Unlock()
	if withDigest {
		d := digest(data)
		metadata["iceflow_sha256"] = hex.EncodeToString(d[:])
	}
	s.versions++
	b := &stored{data: data, etag: fmt.Sprintf(`"0x%X"`, s.versions), metadata: metadata, modified: time.Now().UTC()}
	s.blobs[name] = b
	return b.etag
}

// directory stores a hierarchical-namespace directory entry at the full blob name.
func (s *service) directory(name string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.versions++
	s.blobs[name] = &stored{
		etag: fmt.Sprintf(`"0x%X"`, s.versions), metadata: map[string]string{"hdi_isfolder": "true"},
		modified: time.Now().UTC(), directory: true,
	}
}

// get returns a copy of the blob at the full blob name.
func (s *service) get(name string) (stored, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	b, ok := s.blobs[name]
	if !ok {
		return stored{}, false
	}
	return *b, true
}

// steal makes another holder take the lease on the blob at the full blob name.
func (s *service) steal(name, id string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.blobs[name].lease = id
}

// setFault replaces the service's fault.
func (s *service) setFault(f func(*http.Request) (int, string)) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.fault = f
}

// count returns the number of requests the service received.
func (s *service) count() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.requests
}

func (s *service) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(r.Body)
	if err != nil {
		fail(w, http.StatusBadRequest, "InvalidInput")
		return
	}
	s.handle(w, r, body)
}

func (s *service) handle(w http.ResponseWriter, r *http.Request, body []byte) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.requests++
	h := w.Header()
	h.Set("Date", time.Now().UTC().Format(http.TimeFormat))
	h.Set("x-ms-request-id", fmt.Sprintf("request-%d", s.requests))
	if s.fault != nil {
		if status, code := s.fault(r); status != 0 {
			fail(w, status, code)
			return
		}
	}
	if r.Header.Get("Authorization") != "Bearer "+token {
		fail(w, http.StatusUnauthorized, "NoAuthenticationInformation")
		return
	}
	path, escaped, _ := strings.Cut(strings.TrimPrefix(r.URL.EscapedPath(), "/"), "/")
	name, err := url.PathUnescape(escaped)
	if path != container || err != nil {
		fail(w, http.StatusNotFound, "ContainerNotFound")
		return
	}
	q := r.URL.Query()
	switch {
	case name == "" && r.Method == http.MethodGet && q.Get("restype") == "container" && q.Get("comp") == "list":
		s.list(w, q)
	case name == "":
		fail(w, http.StatusBadRequest, "InvalidUri")
	case r.Method == http.MethodPut && q.Get("comp") == "lease":
		s.lease(w, r, name)
	case r.Method == http.MethodPut && q.Get("comp") == "block":
		s.stage(w, r, name, body)
	case r.Method == http.MethodPut && q.Get("comp") == "blocklist":
		s.commit(w, r, name, body)
	case r.Method == http.MethodPut && q.Get("comp") == "" && r.Header.Get("x-ms-blob-type") == "BlockBlob":
		s.write(w, r, name, body)
	case r.Method == http.MethodGet && q.Get("comp") == "":
		s.download(w, name)
	case r.Method == http.MethodDelete && q.Get("comp") == "":
		s.remove(w, r, name)
	default:
		fail(w, http.StatusBadRequest, "UnsupportedHttpVerb")
	}
}

// fail answers with an Azure error status, code and body.
func fail(w http.ResponseWriter, status int, code string) {
	w.Header().Set("x-ms-error-code", code)
	w.Header().Set("Content-Type", "application/xml")
	w.WriteHeader(status)
	fmt.Fprintf(w, `<?xml version="1.0" encoding="utf-8"?><Error><Code>%s</Code><Message>fake</Message></Error>`, code)
}

// conditions checks a write's ETag and lease conditions against the current blob, returning a failure status.
func conditions(r *http.Request, cur *stored) (int, string) {
	id := r.Header.Get("x-ms-lease-id")
	switch {
	case r.Header.Get("If-Match") != "" && (cur == nil || cur.etag != r.Header.Get("If-Match")):
		return http.StatusPreconditionFailed, "ConditionNotMet"
	case r.Header.Get("If-None-Match") == "*" && cur != nil:
		return http.StatusConflict, "BlobAlreadyExists"
	case cur != nil && cur.lease != "" && id == "":
		return http.StatusPreconditionFailed, "LeaseIdMissing"
	case cur != nil && cur.lease != "" && id != cur.lease:
		return http.StatusPreconditionFailed, "LeaseIdMismatchWithBlobOperation"
	case id != "" && (cur == nil || cur.lease == ""):
		return http.StatusPreconditionFailed, "LeaseNotPresentWithBlobOperation"
	}
	return 0, ""
}

// store replaces the blob at name, discards that name's outstanding stages, keeps its lease and answers 201.
// The interstage probe observed the Put Blob discard; for Put Block List this preserves the fixture's existing rule.
func (s *service) store(w http.ResponseWriter, r *http.Request, name string, data []byte) {
	for key := range s.blocks {
		if key.name == name {
			delete(s.blocks, key)
		}
	}
	metadata := map[string]string{}
	for key, values := range r.Header {
		if rest, ok := strings.CutPrefix(key, "X-Ms-Meta-"); ok {
			metadata[strings.ToLower(rest)] = values[0]
		}
	}
	s.versions++
	b := &stored{data: data, etag: fmt.Sprintf(`"0x%X"`, s.versions), metadata: metadata, modified: time.Now().UTC()}
	if cur := s.blobs[name]; cur != nil {
		b.lease = cur.lease
	}
	s.blobs[name] = b
	w.Header().Set("ETag", b.etag)
	w.Header().Set("Last-Modified", b.modified.Format(http.TimeFormat))
	w.WriteHeader(http.StatusCreated)
}

func (s *service) write(w http.ResponseWriter, r *http.Request, name string, body []byte) {
	if status, code := conditions(r, s.blobs[name]); status != 0 {
		fail(w, status, code)
		return
	}
	s.store(w, r, name, body)
}

func (s *service) stage(w http.ResponseWriter, r *http.Request, name string, body []byte) {
	if cur := s.blobs[name]; cur != nil && cur.lease != "" && r.Header.Get("x-ms-lease-id") != cur.lease {
		fail(w, http.StatusPreconditionFailed, "LeaseIdMissing")
		return
	}
	s.blocks[stagedBlock{name: name, id: r.URL.Query().Get("blockid")}] = body
	w.WriteHeader(http.StatusCreated)
}

func (s *service) commit(w http.ResponseWriter, r *http.Request, name string, body []byte) {
	var list struct {
		Latest []string `xml:"Latest"`
	}
	if err := xml.Unmarshal(body, &list); err != nil {
		fail(w, http.StatusBadRequest, "InvalidXmlDocument")
		return
	}
	if status, code := conditions(r, s.blobs[name]); status != 0 {
		fail(w, status, code)
		return
	}
	var data []byte
	for _, id := range list.Latest {
		block, ok := s.blocks[stagedBlock{name: name, id: id}]
		if !ok {
			fail(w, http.StatusBadRequest, "InvalidBlockList")
			return
		}
		data = append(data, block...)
	}
	s.store(w, r, name, data)
}

func (s *service) download(w http.ResponseWriter, name string) {
	b := s.blobs[name]
	if b == nil {
		fail(w, http.StatusNotFound, "BlobNotFound")
		return
	}
	h := w.Header()
	for key, value := range b.metadata {
		h.Set("x-ms-meta-"+key, value)
	}
	h.Set("ETag", b.etag)
	h.Set("Last-Modified", b.modified.Format(http.TimeFormat))
	h.Set("Content-Length", fmt.Sprint(len(b.data)))
	h.Set("x-ms-blob-type", "BlockBlob")
	w.WriteHeader(http.StatusOK)
	w.Write(b.data)
}

func (s *service) remove(w http.ResponseWriter, r *http.Request, name string) {
	cur := s.blobs[name]
	if cur == nil {
		fail(w, http.StatusNotFound, "BlobNotFound")
		return
	}
	if status, code := conditions(r, cur); status != 0 {
		fail(w, status, code)
		return
	}
	delete(s.blobs, name)
	w.WriteHeader(http.StatusAccepted)
}

func (s *service) lease(w http.ResponseWriter, r *http.Request, name string) {
	cur := s.blobs[name]
	if cur == nil {
		fail(w, http.StatusNotFound, "BlobNotFound")
		return
	}
	id := r.Header.Get("x-ms-lease-id")
	switch action := r.Header.Get("x-ms-lease-action"); {
	case action == "acquire":
		proposed := r.Header.Get("x-ms-proposed-lease-id")
		if cur.lease != "" && cur.lease != proposed {
			fail(w, http.StatusConflict, "LeaseAlreadyPresent")
			return
		}
		cur.lease = proposed
		w.Header().Set("x-ms-lease-id", proposed)
		w.WriteHeader(http.StatusCreated)
	case cur.lease == "":
		fail(w, http.StatusConflict, "LeaseNotPresentWithLeaseOperation")
	case id != cur.lease:
		fail(w, http.StatusConflict, "LeaseIdMismatchWithLeaseOperation")
	case action == "renew":
		w.Header().Set("x-ms-lease-id", id)
		w.WriteHeader(http.StatusOK)
	case action == "release":
		cur.lease = ""
		w.WriteHeader(http.StatusOK)
	default:
		fail(w, http.StatusBadRequest, "InvalidHeaderValue")
	}
}

type listMetadata struct {
	Items []listItem
}

type listItem struct {
	XMLName xml.Name
	Value   string `xml:",chardata"`
}

type listProperties struct {
	LastModified  string `xml:"Last-Modified"`
	ETag          string `xml:"Etag"`
	ContentLength int    `xml:"Content-Length"`
	ResourceType  string `xml:"ResourceType,omitempty"`
}

type listBlob struct {
	Name       string
	Properties listProperties
	Metadata   *listMetadata
}

// listBlobs is a page's Blobs element, which Azure sends even when the page holds no blob.
type listBlobs struct {
	Blob []listBlob
}

// listResult is one page of a flat listing. Like Azure, it echoes Prefix and Marker only when the request specified
// them, so a nil field omits its element.
type listResult struct {
	XMLName    xml.Name  `xml:"EnumerationResults"`
	Container  string    `xml:"ContainerName,attr"`
	Prefix     *string   `xml:"Prefix,omitempty"`
	Marker     *string   `xml:"Marker,omitempty"`
	Blobs      listBlobs `xml:"Blobs"`
	NextMarker string    `xml:"NextMarker"`
}

// list answers one page of a flat listing; a page's marker is the name of its first blob.
func (s *service) list(w http.ResponseWriter, q url.Values) {
	var names []string
	for name := range s.blobs {
		if strings.HasPrefix(name, q.Get("prefix")) && name >= q.Get("marker") {
			names = append(names, name)
		}
	}
	slices.Sort(names)
	result := listResult{Container: container}
	if q.Has("prefix") {
		result.Prefix = new(q.Get("prefix"))
	}
	if q.Has("marker") {
		result.Marker = new(q.Get("marker"))
	}
	if len(names) > s.pageSize {
		result.NextMarker, names = names[s.pageSize], names[:s.pageSize]
	}
	for _, name := range names {
		b := s.blobs[name]
		item := listBlob{Name: name, Properties: listProperties{
			LastModified: b.modified.Format(http.TimeFormat), ETag: b.etag, ContentLength: len(b.data),
		}}
		if b.directory {
			item.Properties.ResourceType = "directory"
		}
		if q.Get("include") == "metadata" {
			item.Metadata = &listMetadata{}
			for key, value := range b.metadata {
				item.Metadata.Items = append(item.Metadata.Items, listItem{XMLName: xml.Name{Local: key}, Value: value})
			}
		}
		result.Blobs.Blob = append(result.Blobs.Blob, item)
	}
	data, err := xml.Marshal(result)
	if err != nil {
		fail(w, http.StatusInternalServerError, "InternalError")
		return
	}
	w.Header().Set("Content-Type", "application/xml")
	w.WriteHeader(http.StatusOK)
	w.Write(append([]byte(xml.Header), data...))
}

// sent is one request as the fake service received it.
type sent struct {
	method string
	// name is the decoded blob name, or empty for a container request.
	name   string
	query  url.Values
	header http.Header
	body   []byte
}

// body is a response body that records how much was read and whether it was closed.
type body struct {
	r      io.Reader
	mu     sync.Mutex
	read   int
	closed bool
}

func (b *body) Read(p []byte) (int, error) {
	n, err := b.r.Read(p)
	b.mu.Lock()
	defer b.mu.Unlock()
	b.read += n
	return n, err
}

// Close records the close and closes the answer's own body, returning its error.
func (b *body) Close() error {
	b.mu.Lock()
	b.closed = true
	b.mu.Unlock()
	if c, ok := b.r.(io.Closer); ok {
		return c.Close()
	}
	return nil
}

// hook replaces how the wire answers a request. serve answers it from the fake service.
type hook func(req *http.Request, serve func() *http.Response) (*http.Response, error)

// wire is an injected http.RoundTripper that writes each request in HTTP/1.1 wire format, parses it back as a server
// would and serves it from the fake service, so the SDK's real request encoding is what the service sees.
type wire struct {
	svc  *service
	hook hook

	mu     sync.Mutex
	sends  []sent
	bodies []*body
}

func newWire(svc *service, h hook) *wire {
	return &wire{svc: svc, hook: h}
}

func (w *wire) RoundTrip(req *http.Request) (*http.Response, error) {
	var buf bytes.Buffer
	if err := req.Write(&buf); err != nil {
		return nil, err
	}
	in, err := http.ReadRequest(bufio.NewReader(&buf))
	if err != nil {
		return nil, err
	}
	data, err := io.ReadAll(in.Body)
	if err != nil {
		return nil, err
	}
	in = in.WithContext(req.Context())
	_, escaped, _ := strings.Cut(strings.TrimPrefix(in.URL.EscapedPath(), "/"), "/")
	name, _ := url.PathUnescape(escaped)
	w.mu.Lock()
	w.sends = append(w.sends, sent{method: in.Method, name: name, query: in.URL.Query(), header: in.Header, body: data})
	w.mu.Unlock()

	serve := func() *http.Response {
		rec := httptest.NewRecorder()
		w.svc.handle(rec, in, data)
		return rec.Result()
	}
	var resp *http.Response
	if w.hook != nil {
		resp, err = w.hook(in, serve)
	} else {
		resp = serve()
	}
	if err != nil {
		return nil, err
	}
	resp.Request = req
	tracked := &body{r: resp.Body}
	resp.Body = tracked
	w.mu.Lock()
	w.bodies = append(w.bodies, tracked)
	w.mu.Unlock()
	return resp, nil
}

// requests returns the requests sent so far.
func (w *wire) requests() []sent {
	w.mu.Lock()
	defer w.mu.Unlock()
	return slices.Clone(w.sends)
}

// open returns the number of response bodies nobody closed.
func (w *wire) open() int {
	w.mu.Lock()
	defer w.mu.Unlock()
	n := 0
	for _, b := range w.bodies {
		b.mu.Lock()
		if !b.closed {
			n++
		}
		b.mu.Unlock()
	}
	return n
}

// reply is an Azure error response to req that the fake service did not produce.
func reply(req *http.Request, status int, code string) *http.Response {
	rec := httptest.NewRecorder()
	rec.Header().Set("Date", time.Now().UTC().Format(http.TimeFormat))
	rec.Header().Set("x-ms-request-id", "fault-request")
	if status == http.StatusUnauthorized {
		rec.Header().Set("WWW-Authenticate", `Bearer authorization_uri=https://login.microsoftonline.com/tenant/oauth2/authorize resource_id=https://storage.azure.com`)
	}
	if status >= 300 && status < 400 {
		rec.Header().Set("Location", "https://elsewhere.example.com/warehouse/iceflow/catalog/current.pb")
	}
	if status == http.StatusTooManyRequests || status == http.StatusServiceUnavailable {
		rec.Header().Set("Retry-After", "0")
	}
	fail(rec, status, code)
	resp := rec.Result()
	resp.Request = req
	return resp
}
