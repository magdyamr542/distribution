package gitoscontent

import (
	"bytes"
	"context"
	"crypto/aes"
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
	uploadSessions map[int64]*uploadSession
	sessionMutex   sync.RWMutex
}

type uploadSession struct {
	uploadID   int64
	chunkCount uint32
	path       string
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
		uploadSessions: make(map[int64]*uploadSession),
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

func unencryptedLengthMetadata(len int64) *contentpb.Metadata {
	return &contentpb.Metadata{
		Annotations: map[string]string{
			"unencryptedLength": strconv.FormatInt(len, 10),
		},
	}
}

func encryptedMetadata(blockSize int) *contentpb.Metadata {
	return &contentpb.Metadata{
		Annotations: map[string]string{
			"gitos.oci.encryption.enabled":   "true",
			"gitos.oci.encryption.blockSize": strconv.FormatInt(int64(blockSize), 10),
		},
	}
}

func isEncrypted(md *contentpb.Metadata) bool {
	return md != nil && md.Annotations != nil && md.Annotations["gitos.oci.encryption.enabled"] == "true"
}

func parseEncryptedBlockSize(md *contentpb.Metadata) (int, error) {
	if !isEncrypted(md) {
		return 0, nil
	}
	blockSizeStr, ok := md.Annotations["gitos.oci.encryption.blockSize"]
	if !ok {
		return 0, nil
	}
	blockSize, err := strconv.ParseInt(blockSizeStr, 0, 0)
	if err != nil {
		return 0, err
	}
	return int(blockSize), nil
}

func parseUnencryptedLength(md *contentpb.Metadata) (int64, error) {
	if md == nil {
		return 0, fmt.Errorf("nil metadata")
	}
	if md.Annotations == nil {
		return 0, fmt.Errorf("no annotations")
	}
	lStr, ok := md.Annotations["unencryptedLength"]
	if !ok {
		return 0, fmt.Errorf("no 'unencryptedLength' key in the annotations")
	}
	len, err := strconv.ParseInt(lStr, 0, 0)
	if err != nil {
		return 0, err
	}
	return len, nil
}

// PutContent stores the []byte content at a location designated by "path"
func (d *driver) PutContent(ctx context.Context, path string, content []byte) error {

	// Check if path has an object already, if this is the case. Delete it after putting this.
	oldObjectAtPath, headErr := d.client.HeadObject(ctx, &contentpb.HeadObjectRequest{
		Scope: d.scope(),
		Locator: &contentpb.ObjectLocator{
			Locator: &contentpb.ObjectLocator_Name{
				Name: path,
			},
		},
	})

	encrypted, err := encryptWithStreamEncryptor(content)
	if err != nil {
		return fmt.Errorf("failed to encrypt content: %w", err)
	}
	md := unencryptedLengthMetadata(int64(len(content)))
	putReq := &contentpb.PutObjectRequest{
		Scope:       d.scope(),
		MediaType:   "application/octet-stream",
		Data:        encrypted,
		DisplayName: path,
		Meta:        md,
		Name:        &path,
	}
	resp, err := d.client.PutObject(ctx, putReq)
	if err != nil {
		return d.parseError(path, err, fmt.Sprintf("PutObject at %s", path))
	}

	if headErr == nil && oldObjectAtPath.Object.Desc.Digest.Value != resp.Object.Desc.Digest.Value {
		_, deleteOldObjectErr := d.client.DeleteObject(ctx, &contentpb.DeleteObjectRequest{
			Scope:  d.scope(),
			Digest: oldObjectAtPath.Object.Desc.Digest,
		})
		if deleteOldObjectErr != nil {
			fmt.Printf("Error deleting old object at path %s with digest %s\n", path, oldObjectAtPath.Object.Desc.Digest.Value)
		}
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
	firstMessage *contentpb.GetObjectChunk
	firstRead    bool
	eof          bool
	buffer       []byte
	decryptor    *FileEncryptor
	ivExtracted  bool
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

		chunkData := chunk.Data

		// Extract IV from first chunk
		if !sr.ivExtracted {
			if len(chunkData) < aes.BlockSize {
				return 0, fmt.Errorf("first chunk too small to contain IV")
			}

			iv := chunkData[:aes.BlockSize]
			chunkData = chunkData[aes.BlockSize:]

			sr.decryptor, err = NewFileDecryptor(iv)
			if err != nil {
				return 0, fmt.Errorf("failed to create decryptor: %w", err)
			}
			sr.ivExtracted = true
		}

		// Decrypt this chunk as part of continuous stream
		if len(chunkData) > 0 {
			sr.buffer = sr.decryptor.Decrypt(chunkData)
		}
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

	encryptor, err := NewFileEncryptor()
	if err != nil {
		return nil, err
	}

	var existingUploadId *int64
	for _, session := range d.uploadSessions {
		if session.path == path {
			existingUploadId = &session.uploadID
		}
	}

	// Begin upload session
	req := &contentpb.BeginUploadRequest{
		Scope:       d.scope(),
		MediaType:   "application/octet-stream",
		DisplayName: path,
		Meta:        encryptedMetadata(aes.BlockSize),
		UploadId:    existingUploadId,
	}

	resp, err := d.client.BeginUpload(ctx, req)
	if err != nil {
		return nil, d.parseError(path, err, fmt.Sprintf("BeginUpload with idempotency key %s", path))
	}

	size := resp.CommittedSize
	if isEncrypted(resp.Meta) {
		blockSize, err := parseEncryptedBlockSize(req.Meta)
		if err != nil {
			return nil, d.parseError(path, err, fmt.Sprintf("parseEncryptedBlockSize from metadata of upload session with idempotency key %s", path))
		}
		if size != 0 {
			size -= uint64(blockSize) // We prepended an IV block before. Don't include its size.
		}
	} else {
		fmt.Printf("Is not encrypted with md %v\n", resp.Meta)
	}

	session := &uploadSession{
		uploadID: resp.UploadId,
		path:     path,
		buffer:   &bytes.Buffer{},
	}

	d.sessionMutex.Lock()
	d.uploadSessions[resp.UploadId] = session
	d.sessionMutex.Unlock()

	return &writer{
		ctx:       ctx,
		driver:    d,
		path:      path,
		name:      path,
		size:      int64(size),
		scope:     resp.Scope,
		uploadID:  resp.UploadId,
		session:   session,
		encryptor: encryptor,
	}, nil
}

// writer implements storagedriver.FileWriter
type writer struct {
	ctx       context.Context
	driver    *driver
	path      string
	uploadID  int64
	scope     *contentpb.Scope
	name      string
	session   *uploadSession
	size      int64
	closed    bool
	encryptor *FileEncryptor
}

func (w *writer) Write(p []byte) (int, error) {
	if w.closed {
		return 0, errors.New("writer is closed")
	}

	n, err := w.session.buffer.Write(p) // Write original data to buffer (NOT encrypted yet)
	w.size += int64(n)                  // Track original data size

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

	// Get the plaintext data from buffer
	plaintextData := make([]byte, w.session.buffer.Len())
	copy(plaintextData, w.session.buffer.Bytes())
	w.session.buffer.Reset()

	// Encrypt this chunk as part of the continuous stream
	encryptedData := w.encryptor.Encrypt(plaintextData)

	w.session.chunkCount++

	// For the first chunk, prepend the IV
	var dataToSend []byte
	if w.session.chunkCount == 1 {
		dataToSend = append(w.encryptor.GetIV(), encryptedData...)
	} else {
		dataToSend = encryptedData
	}

	// For simplicity, we'll send chunks one by one
	// In a real implementation, you'd want to use the streaming WriteChunk
	req := &contentpb.WriteChunkRequest{
		Scope:       w.scope,
		UploadId:    w.uploadID,
		Data:        dataToSend,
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
	md := unencryptedLengthMetadata(w.Size())
	req := &contentpb.CommitUploadRequest{
		Scope:    w.scope,
		UploadId: w.uploadID,
		Meta:     md,
		Name:     &w.name,
	}
	_, err := w.driver.client.CommitUpload(ctx, req)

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
		Scope: d.scope(),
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

	lenUnencrypted, err := parseUnencryptedLength(resp.Object.Desc.Meta)
	if err != nil {
		return nil, d.parseError(path, err, fmt.Sprintf("parseUnencryptedLength with name %s", path))
	}

	return storagedriver.FileInfoInternal{
		FileInfoFields: storagedriver.FileInfoFields{
			Path:    path,
			IsDir:   false,
			Size:    lenUnencrypted,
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
			Scope:      d.scope(),
			NamePrefix: &path,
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
			_, err = d.client.DeleteObject(ctx, &contentpb.DeleteObjectRequest{
				Scope:  d.scope(),
				Digest: rf.Target,
			})
			if err != nil {
				return fmt.Errorf("failed deleting object behind named ref with name %s: %w", rf.Name, err)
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
