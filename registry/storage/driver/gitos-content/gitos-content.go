package gitoscontent

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	storagedriver "github.com/distribution/distribution/v3/registry/storage/driver"
	"github.com/distribution/distribution/v3/registry/storage/driver/base"
	"github.com/distribution/distribution/v3/registry/storage/driver/factory"

	// Import your generated protobuf client
	contentpb "github.com/distribution/distribution/v3/internal/gen/gitos/content"
)

const driverName = "gitos-content"

// Default parameters
const (
	defaultChunkSize = 5 * 1024 * 1024   // 5MB default chunk size
	maxChunkSize     = 100 * 1024 * 1024 // 100MB max chunk size
)

// DriverParameters encapsulates all driver parameters
type DriverParameters struct {
	Endpoint      string // gRPC endpoint
	Namespace     string // Default namespace (scope)
	Tenant        string // Optional tenant for multi-tenancy
	ChunkSize     int    // Upload chunk size
	RootDirectory string // Root path prefix
	Insecure      bool   // Use insecure connection
}

func init() {
	factory.Register(driverName, &contentServiceDriverFactory{})
}

// contentServiceDriverFactory implements the factory.StorageDriverFactory interface
type contentServiceDriverFactory struct{}

func (factory *contentServiceDriverFactory) Create(ctx context.Context, parameters map[string]interface{}) (storagedriver.StorageDriver, error) {
	return FromParameters(ctx, parameters)
}

var _ storagedriver.StorageDriver = &driver{}

type driver struct {
	client        contentpb.ContentServiceClient
	conn          *grpc.ClientConn
	namespace     string
	tenant        string
	chunkSize     int
	rootDirectory string

	// For managing upload sessions
	uploadSessions map[string]*uploadSession
	sessionMutex   sync.RWMutex
}

type uploadSession struct {
	uploadID   string
	chunkCount uint32
	buffer     *bytes.Buffer
}

type baseEmbed struct {
	base.Base
}

// Driver is a storagedriver.StorageDriver implementation backed by ContentService
type Driver struct {
	baseEmbed
}

// FromParameters constructs a new Driver with given parameters
func FromParameters(ctx context.Context, parameters map[string]interface{}) (*Driver, error) {
	endpoint := parameters["endpoint"]
	if endpoint == nil || fmt.Sprint(endpoint) == "" {
		return nil, fmt.Errorf("no endpoint parameter provided")
	}

	namespace := parameters["namespace"]
	if namespace == nil || fmt.Sprint(namespace) == "" {
		return nil, fmt.Errorf("no namespace parameter provided")
	}

	tenant := parameters["tenant"]
	if tenant == nil {
		tenant = ""
	}

	chunkSize, err := getParameterAsInteger(parameters, "chunksize", defaultChunkSize, 1024, maxChunkSize)
	if err != nil {
		return nil, err
	}

	rootDirectory := parameters["rootdirectory"]
	if rootDirectory == nil {
		rootDirectory = ""
	}

	insecureBool := false
	insecure := parameters["insecure"]
	switch insecure := insecure.(type) {
	case string:
		b, err := strconv.ParseBool(insecure)
		if err != nil {
			return nil, fmt.Errorf("the insecure parameter should be a boolean")
		}
		insecureBool = b
	case bool:
		insecureBool = insecure
	case nil:
		// do nothing
	default:
		return nil, fmt.Errorf("the insecure parameter should be a boolean")
	}

	params := DriverParameters{
		Endpoint:      fmt.Sprint(endpoint),
		Namespace:     fmt.Sprint(namespace),
		Tenant:        fmt.Sprint(tenant),
		ChunkSize:     chunkSize,
		RootDirectory: fmt.Sprint(rootDirectory),
		Insecure:      insecureBool,
	}

	return New(ctx, params)
}

// getParameterAsInteger converts parameters[name] to int and ensures it's in range
func getParameterAsInteger(parameters map[string]interface{}, name string, defaultValue, min, max int) (int, error) {
	v := defaultValue
	if p := parameters[name]; p != nil {
		if _, err := fmt.Sscanf(fmt.Sprint(p), "%d", &v); err != nil {
			return 0, fmt.Errorf("%s parameter must be an integer, %v invalid", name, p)
		}
	}
	if v < min || v > max {
		return 0, fmt.Errorf("the %s %d parameter should be between %d and %d", name, v, min, max)
	}
	return v, nil
}

// New constructs a new Driver with the given parameters
func New(ctx context.Context, params DriverParameters) (*Driver, error) {
	var opts []grpc.DialOption
	if params.Insecure {
		opts = append(opts, grpc.WithTransportCredentials(insecure.NewCredentials()))
	}

	conn, err := grpc.NewClient(params.Endpoint, opts...)
	if err != nil {
		return nil, fmt.Errorf("failed to connect to ContentService: %v", err)
	}

	client := contentpb.NewContentServiceClient(conn)

	d := &driver{
		client:         client,
		conn:           conn,
		namespace:      params.Namespace,
		tenant:         params.Tenant,
		chunkSize:      params.ChunkSize,
		rootDirectory:  params.RootDirectory,
		uploadSessions: make(map[string]*uploadSession),
	}

	return &Driver{
		baseEmbed: baseEmbed{
			Base: base.Base{
				StorageDriver: d,
			},
		},
	}, nil
}

// Implement the storagedriver.StorageDriver interface

func (d *driver) Name() string {
	return driverName
}

// GetContent retrieves the content stored at "path" as a []byte
func (d *driver) GetContent(ctx context.Context, path string) ([]byte, error) {
	reader, err := d.Reader(ctx, path, 0)
	if err != nil {
		return nil, err
	}
	defer reader.Close()
	return io.ReadAll(reader)
}

func (d *driver) scope() *contentpb.Scope {
	return &contentpb.Scope{
		Namespace: d.namespace,
		Tenant:    d.tenant,
	}
}

// PutContent stores the []byte content at a location designated by "path"
func (d *driver) PutContent(ctx context.Context, path string, contents []byte) error {
	putReq := &contentpb.PutObjectRequest{
		Scope:       d.scope(),
		MediaType:   "application/octet-stream",
		Data:        contents,
		DisplayName: path,
	}
	resp, err := d.client.PutObject(ctx, putReq)
	if err != nil {
		return d.parseError(path, err, fmt.Sprintf("PutObject at %s", path))
	}

	refReq := &contentpb.PutNamedRefRequest{
		Scope:     d.scope(),
		MediaType: "application/octet-stream",
		Name:      path,
		Target:    resp.Object.Desc.Digest,
	}
	_, err = d.client.PutNamedRef(ctx, refReq)
	if err != nil {
		return d.parseError(path, err, fmt.Sprintf("PutNamedRef at %s for %s", path, resp.Object.Desc.Digest))
	}

	return nil
}

// Reader retrieves an io.ReadCloser for the content stored at "path" with offset
func (d *driver) Reader(ctx context.Context, path string, offset int64) (io.ReadCloser, error) {
	var byteRange *contentpb.ByteRange
	if offset > 0 {
		byteRange = &contentpb.ByteRange{
			Offset: uint64(offset),
			Length: 0, // 0 means to EOF
		}
	}

	req := &contentpb.GetObjectRequest{
		Scope: d.scope(),
		Locator: &contentpb.ObjectLocator{
			Locator: &contentpb.ObjectLocator_Name{
				Name: path,
			},
		},
		Range: byteRange,
	}

	stream, err := d.client.GetObject(ctx, req)
	if err != nil {
		return nil, d.parseError(path, err, fmt.Sprintf("GetObject at name %s", path))
	}

	// Read first message to trigger any stream-level errors
	firstMsg, err := stream.Recv()
	if err != nil {
		return nil, d.parseError(path, err, fmt.Sprintf("GetObject at name %s", path))
	}

	return &streamReader{
		stream:       stream,
		firstMessage: firstMsg, // Store for later reading

	}, nil
}

// streamReader wraps the gRPC stream as an io.ReadCloser
type streamReader struct {
	stream       contentpb.ContentService_GetObjectClient
	buffer       []byte
	eof          bool
	firstMessage *contentpb.GetObjectChunk
	firstRead    bool
}

func (sr *streamReader) Read(p []byte) (int, error) {

	if sr.eof && len(sr.buffer) == 0 {
		return 0, io.EOF
	}

	if len(sr.buffer) == 0 {

		var chunk *contentpb.GetObjectChunk
		var err error

		if !sr.firstRead {
			chunk = sr.firstMessage
			sr.firstRead = true
		} else {
			chunk, err = sr.stream.Recv()
		}

		if err == io.EOF {
			sr.eof = true
			return 0, io.EOF
		}
		if err != nil {
			return 0, err
		}
		sr.buffer = chunk.Data
	}

	n := copy(p, sr.buffer)
	sr.buffer = sr.buffer[n:]
	return n, nil
}

func (sr *streamReader) Close() error {
	return nil
}

// Writer returns a FileWriter for resumable uploads
func (d *driver) Writer(ctx context.Context, path string, appendMode bool) (storagedriver.FileWriter, error) {
	if appendMode {
		// Check if file exists and has zero size
		_, err := d.Stat(ctx, path)
		if err == nil {
			// File exists - for simplicity, we don't support appending to existing files
			return nil, storagedriver.Error{
				DriverName: driverName,
				Detail:     fmt.Errorf("append to existing file not supported: %s", path),
			}
		}
	}

	// Begin upload session
	req := &contentpb.BeginUploadRequest{
		Scope:          d.scope(),
		MediaType:      "application/octet-stream",
		IdempotencyKey: path,
		DisplayName:    path,
	}

	resp, err := d.client.BeginUpload(ctx, req)
	if err != nil {
		return nil, d.parseError(path, err, fmt.Sprintf("BeginUpload with idempotency key %s", path))
	}

	session := &uploadSession{
		uploadID: resp.UploadId,
		buffer:   &bytes.Buffer{},
	}

	d.sessionMutex.Lock()
	d.uploadSessions[resp.UploadId] = session
	d.sessionMutex.Unlock()

	return &writer{
		ctx:      ctx,
		driver:   d,
		path:     path,
		name:     path,
		size:     int64(resp.CommittedSize),
		scope:    resp.Scope,
		uploadID: resp.UploadId,
		session:  session,
	}, nil
}

// writer implements storagedriver.FileWriter
type writer struct {
	ctx      context.Context
	driver   *driver
	path     string
	uploadID string
	scope    *contentpb.Scope
	name     string
	session  *uploadSession
	size     int64
	closed   bool
}

func (w *writer) Write(p []byte) (int, error) {
	if w.closed {
		return 0, errors.New("writer is closed")
	}

	n, err := w.session.buffer.Write(p)
	w.size += int64(n)

	// Flush if buffer is large enough
	if w.session.buffer.Len() >= w.driver.chunkSize {
		if err := w.flush(); err != nil {
			return n, err
		}
	}

	return n, err
}

func (w *writer) flush() error {
	if w.session.buffer.Len() == 0 {
		return nil
	}

	data := make([]byte, w.session.buffer.Len())
	copy(data, w.session.buffer.Bytes())
	w.session.buffer.Reset()
	w.session.chunkCount++

	// For simplicity, we'll send chunks one by one
	// In a real implementation, you'd want to use the streaming WriteChunk
	req := &contentpb.WriteChunkRequest{
		Scope:       w.scope,
		UploadId:    w.uploadID,
		Data:        data,
		ChunkNumber: w.session.chunkCount,
	}

	stream, err := w.driver.client.WriteChunk(w.ctx)
	if err != nil {
		return err
	}

	if err := stream.Send(req); err != nil {
		return err
	}

	_, err = stream.CloseAndRecv()
	return err
}

func (w *writer) Size() int64 {
	return w.size
}

func (w *writer) Close() error {
	if w.closed {
		return fmt.Errorf("already closed")
	}
	w.closed = true
	return w.flush()
}

func (w *writer) Cancel(ctx context.Context) error {
	if w.closed {
		return nil
	}
	w.closed = true

	req := &contentpb.AbortUploadRequest{
		UploadId: w.uploadID,
		Scope:    w.scope,
	}

	_, err := w.driver.client.AbortUpload(ctx, req)

	w.driver.sessionMutex.Lock()
	delete(w.driver.uploadSessions, w.uploadID)
	w.driver.sessionMutex.Unlock()

	return err
}

func (w *writer) Commit(ctx context.Context) error {
	if err := w.Close(); err != nil {
		return err
	}

	req := &contentpb.CommitUploadRequest{
		Scope:    w.scope,
		UploadId: w.uploadID,
	}
	commitRes, err := w.driver.client.CommitUpload(ctx, req)

	if err == nil {
		refReq := &contentpb.PutNamedRefRequest{
			Scope:     w.scope,
			MediaType: "application/octet-stream",
			Name:      w.name,
			Target:    commitRes.Object.Desc.Digest,
		}
		_, err = w.driver.client.PutNamedRef(ctx, refReq)
	}

	w.driver.sessionMutex.Lock()
	delete(w.driver.uploadSessions, w.uploadID)
	w.driver.sessionMutex.Unlock()

	return err
}

// Stat retrieves the FileInfo for the given path
func (d *driver) Stat(ctx context.Context, path string) (storagedriver.FileInfo, error) {
	if path == "" || path == "/" {
		return storagedriver.FileInfoInternal{FileInfoFields: storagedriver.FileInfoFields{
			Path:  path,
			IsDir: true,
		}}, nil
	}

	req := &contentpb.HeadObjectRequest{
		Scope: &contentpb.Scope{
			Namespace: d.namespace,
			Tenant:    d.tenant,
		},
		Locator: &contentpb.ObjectLocator{
			Locator: &contentpb.ObjectLocator_Name{
				Name: path,
			},
		},
	}

	resp, err := d.client.HeadObject(ctx, req)
	if err != nil {
		return nil, d.parseError(path, err, fmt.Sprintf("HeadObject with name %s", path))
	}

	return storagedriver.FileInfoInternal{
		FileInfoFields: storagedriver.FileInfoFields{
			Path:    path,
			IsDir:   false,
			Size:    int64(resp.Object.Desc.Size),
			ModTime: resp.Object.CreatedAt.AsTime(),
		},
	}, nil
}

// List returns a list of objects that are direct descendants of the given path
func (d *driver) List(ctx context.Context, path string) ([]string, error) {
	// ContentService doesn't have hierarchical paths like filesystem
	// We'll simulate this by using name prefixes
	prefix := path
	if prefix != "" && !strings.HasSuffix(prefix, "/") {
		prefix += "/"
	}

	req := &contentpb.ListObjectsRequest{
		Scope: &contentpb.Scope{
			Namespace: d.namespace,
			Tenant:    d.tenant,
		},
		NamePrefix: &prefix,
	}

	resp, err := d.client.ListObjects(ctx, req)
	if err != nil {
		return nil, d.parseError(path, err, fmt.Sprintf("ListObjects with prefix %s", prefix))
	}

	var results []string
	for _, obj := range resp.Objects {
		// Convert back to storage driver path format
		name := obj.DisplayName
		if d.rootDirectory != "" {
			name = "/" + name
		}
		results = append(results, name)
	}

	return results, nil
}

// Move moves an object from sourcePath to destPath
func (d *driver) Move(ctx context.Context, sourcePath, destPath string) error {
	srcNamedRef, err := d.client.GetNamedRef(ctx, &contentpb.GetNamedRefRequest{
		Scope: d.scope(),
		Name:  sourcePath,
	})
	if err != nil {
		return err
	}

	_, err = d.client.PutNamedRef(ctx, &contentpb.PutNamedRefRequest{
		Scope:     d.scope(),
		MediaType: "application/octet-stream",
		Name:      destPath,
		Target:    srcNamedRef.Ref.Target,
	})
	if err != nil {
		return err
	}

	_, err = d.client.DeleteNamedRef(ctx, &contentpb.DeleteNamedRefRequest{
		Scope: d.scope(),
		Name:  sourcePath,
	})
	if err != nil {
		return err
	}

	return nil
}

// Delete recursively deletes all objects stored at "path" and its subpaths
func (d *driver) Delete(ctx context.Context, path string) error {
	for {
		rfs, err := d.client.ListNamedRefs(ctx, &contentpb.ListNamedRefsRequest{
			Scope:  d.scope(),
			Prefix: &path,
		})
		if err != nil {
			return fmt.Errorf("failed getting named refs with prefix %s: %w", path, err)
		}
		if len(rfs.Refs) == 0 {
			break
		}

		for _, rf := range rfs.Refs {
			_, err := d.client.DeleteNamedRef(ctx, &contentpb.DeleteNamedRefRequest{
				Scope: d.scope(),
				Name:  rf.Name,
			})
			if err != nil {
				return fmt.Errorf("failed deleting named ref with name %s: %w", rf.Name, err)
			}
		}
	}

	return nil
}

// RedirectURL is not supported by ContentService
func (d *driver) RedirectURL(r *http.Request, path string) (string, error) {
	// ContentService doesn't support redirect URLs
	return "", nil
}

// Walk traverses the filesystem - not fully implemented due to ContentService limitations
func (d *driver) Walk(ctx context.Context, path string, f storagedriver.WalkFn, options ...func(*storagedriver.WalkOptions)) error {
	return fmt.Errorf("not implemented")
}

// parseError converts gRPC errors to storage driver errors
func (d *driver) parseError(path string, err error, details string) error {
	if err == nil {
		return nil
	}

	st, ok := status.FromError(err)
	if !ok {
		return storagedriver.Error{
			DriverName: driverName,
			Detail:     err,
		}
	}

	switch st.Code() {
	case codes.NotFound:
		return storagedriver.PathNotFoundError{
			Path:       path,
			DriverName: driverName,
		}
	case codes.InvalidArgument:
		return storagedriver.InvalidPathError{
			Path:       path,
			DriverName: driverName,
		}
	default:
		return storagedriver.Error{
			DriverName: driverName,
			Detail:     err,
		}
	}
}
